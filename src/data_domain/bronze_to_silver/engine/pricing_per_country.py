# Databricks notebook source
# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------

import logging

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_partition, latest_by_str
from pycoritas.utils.tz import get_current_date

from src.project import task_init
from src.utils.pricing_engine import (
    add_pricing_extra_logic_jm,
    add_pricing_extra_logic_ni,
    add_pricing_extra_logic_pr,
    add_pricing_extra_logic_sv,
)

# COMMAND ----------

log = logging.getLogger(__name__)

spark, _, conf, docs = task_init()

DATA_LAKE_URI = conf.dls.dls_uri
PRESALES_OFFICES = conf.silver.tables.presales_offices
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
CONF_TAXES = conf.bronze.tables.config_impuestos
CONF_PRICES = conf.silver.tables.config_price
CONF_GRUPO_MATERIAL = conf.bronze.tables.segmentos_creditos
SILVER_TABLE_ACTIVE_ROUTES = conf.silver.tables.active_routes

country_cd = conf.country_cd
y2330_table = f"{BRONZE_CATALOG}.sap_integration.y2330_{country_cd}"
y2327_table = f"{BRONZE_CATALOG}.sap_integration.y2327_{country_cd}"
y2328_table = f"{BRONZE_CATALOG}.sap_integration.y2328_{country_cd}"
y2329_table = f"{BRONZE_CATALOG}.sap_integration.y2329_{country_cd}"
y2400_table = f"{BRONZE_CATALOG}.sap_integration.y2400_{country_cd}"
prices_per_country = f"{conf.silver.tables.engine_prices}_{country_cd}"

# COMMAND ----------
log.info("Building princing data")

current_date = get_current_date()
main_columns_to_group = [
    "cliente_id",
    "material_id",
    "ruta_id",
    "pais_cd",
]

y2400_base_columns = [
    "fuente_cd",
    "price_id",
    "pais_cd",
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "condition_amount_val",
]

y2400_extra_columns = ["grupo_articulo_cd", "grupo_material_cd"]

country_logic_functions = {
    "SV": add_pricing_extra_logic_sv,
    "NI": add_pricing_extra_logic_ni,
    "PR": add_pricing_extra_logic_pr,
    "JM": add_pricing_extra_logic_jm,
}


def apply_country_specific_logic(price_details_df, taxes_df, **kwargs):
    country = country_cd.upper()
    func = country_logic_functions.get(country)
    if func:
        if country == "NI":
            return func(
                price_details_df,
                taxes_df,
                kwargs["units_per_box_df"],
                kwargs["base_prices_df"],
            )
        elif country == "PR":
            return func(price_details_df, taxes_df)
        elif country == "SV":
            return func(price_details_df, taxes_df)
        elif country == "JM":
            return func(price_details_df, taxes_df)
    else:
        return price_details_df


# COMMAND ----------
log.info("Reading main tables")

presales_offices = spark.read.table(PRESALES_OFFICES)
taxes_df = spark.read.table(CONF_TAXES)

rutas_activas_df = spark.read.table(SILVER_TABLE_ACTIVE_ROUTES).select(
    "ruta_id", "organizacion_de_ventas_id"
)

price_condition = spark.read.table(CONF_PRICES).select(
    F.col("organizacion_ventas").alias("organizacion_de_ventas_id"),
    F.col("condicion").alias("price_id"),
    F.col("pais").alias("pais_cd"),
    F.col("tipo").alias("pricing_type"),
)

segmentos_creditos = (
    spark.read.table(CONF_GRUPO_MATERIAL)
    .select(
        F.col("organizacion_de_ventas").alias("organizacion_de_ventas_id"),
        F.col("grupo_material").alias("grupo_material_id"),
        F.col("segmento_credito").alias("segmento_credito_id"),
    )
    .distinct()
)

units_per_box_df = latest_by_str(
    (
        spark.read.table(y2330_table)
        .select(
            F.col("MATNR").alias("material_id"),
            F.col("UNIDADESXP").cast(T.IntegerType()).alias("units_per_box_val"),
            F.col("KONDM").alias("grupo_material_id"),
            F.col("MATKL").alias("grupo_articulo_id"),
            F.col("fecha").alias("fecha_dt"),
            F.substring(F.col("IDPROCESO"), 3, 6).alias("ruta_id"),
        )
        .distinct()
    ),
    col="fecha_dt",
    drop_col=True,
)

route_lists = latest_by_partition(
    (
        spark.read.table(y2327_table)
        .select(
            F.substring(F.col("IDPROCESO"), 3, 6).alias("ruta_id"),
            F.col("CODIGO").alias("price_list_id"),
            F.col("DESCRIPCIO").alias("description_cd"),
            F.col("DESCUENTO").alias("discount_val"),
            F.col("RECARGO").alias("recharge_val"),
            F.col("MONEDA").alias("currency_id"),
            F.col("FECHADATA").alias("fecha_data_str"),
        )
        .distinct()
    ),
    filter="fecha_data_str",
    partition="ruta_id",
)

material_prices = latest_by_partition(
    (
        spark.read.table(y2328_table)
        .select(
            F.substring(F.col("IDPROCESO"), 3, 6).alias("ruta_id"),
            F.col("ARTICULO").alias("material_id"),
            F.col("LISTA").alias("price_list_id"),
            F.round(F.col("PRECIO") * 10000).cast(T.DoubleType()).alias("price_val"),
            F.col("FECHADATA").alias("fecha_data_str"),
        )
        .distinct()
    ),
    filter="fecha_data_str",
    partition="ruta_id",
)

client_lists = latest_by_partition(
    (
        spark.read.table(y2329_table)
        .select(
            F.substring(F.col("IDPROCESO"), 3, 6).alias("ruta_id"),
            F.col("LISTAPRECI").alias("price_list_id"),
            F.col("CODIGO").alias("cliente_id"),
            F.col("FECHADATA").alias("fecha_data_str"),
        )
        .distinct()
    ),
    filter="fecha_data_str",
    partition="ruta_id",
)

base_prices = latest_by_partition(
    spark.read.table(y2400_table)
    .filter(F.col("KBETR") > 0)
    .select(
        F.col("FUENTE").alias("fuente_cd"),
        F.col("KSCHL").alias("price_id"),
        F.col("LAND1").alias("pais_cd"),
        F.col("VKORG").alias("organizacion_de_ventas_id"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
        F.col("MATNR").alias("material_id"),
        F.col("KPEIN").alias("condition_amount_val"),
        F.col("KMEIN").alias("price_base_unit_cd"),
        F.round(F.col("KBETR") * 10000, 0)
        .cast(T.IntegerType())
        .alias("price_base_val"),
        F.col("KONDM").alias("grupo_material_cd"),
        F.col("MATKL").alias("grupo_articulo_cd"),
        F.col("fecha"),
    )
    .distinct(),
    filter="fecha",
    partition="material_id",
    drop_filter=True,
)

# COMMAND ----------


price_details = (
    client_lists.join(
        material_prices,
        on=["price_list_id", "ruta_id"],
    )
    .join(route_lists, on=["price_list_id", "ruta_id"])
    .join(presales_offices, on=["ruta_id"])
)
# COMMAND ----------
rutas_organizacion_price = price_condition.join(
    rutas_activas_df, on=["organizacion_de_ventas_id"], how="inner"
)

# Aplicar logica extra add_pricing_extra_logic_{pais_cd}
price_details = apply_country_specific_logic(
    price_details,
    taxes_df,
    units_per_box_df=units_per_box_df,
    base_prices_df=base_prices,
)

price_details = price_details.join(rutas_organizacion_price, on=["pais_cd", "ruta_id"])

# pricing definitions per country (LISTA and BASE)
base_prices = base_prices.select(
    *y2400_base_columns, "material_id", "price_base_unit_cd", "price_base_val"
).distinct()

# Taxes are on the organizational level, as such, we need to apply the join without
# worrying about specifit offices
price_details_of = price_details.filter(F.col("price_id").isin(["ZIRE", "ZPV1"])).join(
    base_prices.drop("oficina_de_ventas_id"),
    on=["pais_cd", "organizacion_de_ventas_id", "price_id", "material_id"],
    how="left",
)

# Meanwhile, (suggested prices and base variations) are granular to the office level
price_details_org = price_details.join(
    base_prices.filter(~(F.col("price_id").isin(["ZIRE", "ZPV1"]))),
    on=[
        "pais_cd",
        "organizacion_de_ventas_id",
        "oficina_de_ventas_id",
        "price_id",
        "material_id",
    ],
    how="left",
)

price_details = price_details_org.unionByName(price_details_of)

price_details = price_details.withColumn(
    "price_val",
    F.when(
        F.col("pricing_type") == "Base",
        F.col("price_base_val"),
    ).otherwise(F.col("price_val")),
).drop("price_base_val")

# COMMAND ----------

units_per_box_df = units_per_box_df.drop("grupo_articulo_cd")

price_details = price_details.join(
    units_per_box_df, on=["material_id", "ruta_id"], how="left"
)

# Some `price_id`s have may not have an associated `price_val` and we don't care
# about such entries, as they provide no info whatsoever for the data
price_details = price_details.where(F.col("price_val").isNotNull())

# COMMAND ----------

# Adding credit segment to our skus without discarding unmatched records
price_details = price_details.join(
    segmentos_creditos,
    on=[
        "organizacion_de_ventas_id",
        "grupo_material_id",
    ],
    how="left",
).dropDuplicates()

# COMMAND ----------

write_to_datalake(
    price_details,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd", "price_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=prices_per_country,
    full_table_path=resolve_full_table_path(prices_per_country),
    retention_days=7,
)
