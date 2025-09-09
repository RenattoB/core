# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import pyspark.sql.functions as F

from functools import reduce
from typing import Union, List
from pyspark.sql import DataFrame
from src.utils.locals import infer_country
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
DATA_LAKE_URI = conf.dls.dls_uri
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)

country_cd = conf.country_cd
y0638_table = f"{BRONZE_CATALOG}.sap_integration.y0638_{country_cd}"
dsd_vc_vp_table = f"{BRONZE_CATALOG}.sap_integration.dsd_vc_vp_{country_cd}"

presales_office_per_country = f"{conf.silver.tables.presales_offices}_{country_cd}"

# COMMAND ----------

# office source matrix logic
# will add office_source_{office_source_}_flag column per office_source
office_sources = {
    "y0638": {},
    "dsd_vc_vp": {},
}

office_source_flag_template = "office_source_{office_source}_flag"

office_sources = {
    office_source: {
        "alias": office_source_flag_template.format(office_source=office_source),
        "value": {
            # flag values according to
            # current naming conventions
            # in datalake
            True: F.lit("X"),
            False: F.lit(""),
        },
    }
    for office_source in office_sources
}

office_source_flag_cols = [
    office_source["alias"] for _, office_source in office_sources.items()
]


def mark_office_sources(
    marked_office_sources: Union[str, List[str]],
    office_sources: dict,
):
    # office_sources parameter polymorphism
    # final logic will always take a list
    # of office_sources to try and match
    if isinstance(marked_office_sources, str):
        marked_office_sources = [marked_office_sources]

    return [
        office_source_col["value"][office_source in marked_office_sources].alias(
            office_source_col["alias"]
        )
        for office_source, office_source_col in office_sources.items()
    ]


# COMMAND ----------

# This is most of the data we need to construct our data flows
# the only issue so far, is that it does not contain the country
# hence, we infer it from the field sales_office_id, which allow
# us to obtain the correct country most of the times.
presales_offices = (
    spark.table(y0638_table)
    .select(
        F.col("ROUTE").alias("ruta_id"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
        F.col("INACT").alias("enabled_route_flag"),
        F.col("MC1").alias("mc1_flag"),
        F.col("INTPIPO").alias("pwst_flag"),
        F.col("ACCYALO").alias("yalo_flag"),
        F.col("CAPULLOPV").alias("capullo_flag"),
    )
    .where(F.col("enabled_route_flag") != "X")
    .distinct()
).select(
    "*",
    # For each source,
    # one should complete all route
    # information and mark corresponding
    # office source flags
    *mark_office_sources("y0638", office_sources),
)

# COMMAND ----------

# pre-planned visits, contains
# additional sales offices to
# y0638
visits_plan = (
    spark.table(dsd_vc_vp_table)
    .select(
        F.col("ROUTE").alias("ruta_id"), F.col("AUTH").alias("oficina_de_ventas_id")
    )
    .distinct()
)


visits_plan_offices = (
    presales_offices.drop(
        *office_source_flag_cols,
        "oficina_de_ventas_id",
    )
    .join(
        visits_plan,
        on="ruta_id",
        how="inner",
    )
    .select(
        "*",
        # marking office source
        *mark_office_sources("dsd_vc_vp", office_sources),
    )
    .dropDuplicates()
)

# COMMAND ----------

# unifying office sources using
# a common table
# and exclusive tables per each office source

# common
common_plan_offices = (
    presales_offices.drop(*office_source_flag_cols)
    .join(
        visits_plan.drop(*office_source_flag_cols),
        on=[
            "ruta_id",
            "oficina_de_ventas_id",
        ],
        how="inner",
    )
    .select(
        "*",
        # marking all offices as source
        *mark_office_sources(office_sources.keys(), office_sources),
    )
)

# exclusive
# Offices left out in prior logic, only present on
# y0638 table but not on visits plan table
only_presales_offices = presales_offices.join(
    common_plan_offices,
    on=[
        "ruta_id",
        "oficina_de_ventas_id",
    ],
    how="left_anti",
)

# exclusive
# Offices added also in prior logic, only present on
# in visits table but not on y0638 table
only_visits_plan_offices = visits_plan_offices.join(
    common_plan_offices,
    on=[
        "ruta_id",
        "oficina_de_ventas_id",
    ],
    how="left_anti",
)

presales_unified_offices = reduce(
    DataFrame.unionByName,
    [
        common_plan_offices,
        only_presales_offices,
        only_visits_plan_offices,
    ],
)

presales_unified_offices = infer_country(
    presales_unified_offices, "oficina_de_ventas_id"
)

# COMMAND ----------

presales_office_path = resolve_full_table_path(presales_office_per_country)

write_to_datalake(
    presales_unified_offices,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("mergeSchema", "true")
    ),
    full_table_name=presales_office_per_country,
    full_table_path=presales_office_path,
    retention_days=7,
)
