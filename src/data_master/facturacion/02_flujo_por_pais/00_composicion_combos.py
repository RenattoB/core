# Databricks notebook source

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.renamer import renamer

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
DATA_LAKE_URI = conf.dls.dls_uri
COMPOSICION_COMBOS = conf.silver.tables.composicion_combos
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
INTEGRATIONS_CATALOG = conf.integrations_catalog

country_cd = conf.country_cd.upper()

# COMMAND ----------
try:
    composicion_combos_df = spark.table(
        f"{BRONZE_CATALOG}.sap_integration.zpack_{country_cd}"
    )
except Exception as e:
    schema = T.StructType(
        [
            T.StructField("MANDT", T.StringType(), True),
            T.StructField("VKORG", T.StringType(), True),
            T.StructField("MATPRINC", T.StringType(), True),
            T.StructField("MATEQUIV", T.StringType(), True),
            T.StructField("QTYPRINC", T.DecimalType(38, 18), True),
            T.StructField("QTYEQUIV", T.DecimalType(38, 18), True),
            T.StructField("ZCTA_COSTO", T.StringType(), True),
            T.StructField("ZCTA_INGRESO", T.StringType(), True),
            T.StructField("AUFNR", T.StringType(), True),
            T.StructField("SPLITAPO", T.StringType(), True),
            T.StructField("REGALIA", T.StringType(), True),
            T.StructField("EMPRESA", T.StringType(), True),
            T.StructField("SOURCE", T.StringType(), True),
            T.StructField("fuente_cd", T.StringType(), True),
            T.StructField("execution_date_dt", T.StringType(), True),
        ]
    )
    composicion_combos_df = spark.createDataFrame([], schema)

composicion_combos_df = renamer(
    df=composicion_combos_df, name_override="zpack", keep_not_founds=False
)

composicion_combos_df = composicion_combos_df.withColumn(
    "split_logistica_flag",
    F.when(F.col("split_logistica_flag") == "S", F.lit(1)).when(
        F.col("split_logistica_flag") == "N", F.lit(0)
    ),
).withColumn(
    "regalia_flag", F.when(F.col("regalia_flag") == "R", F.lit(1)).otherwise(0)
)


# COMMAND ----------
# Guardamos la tabla por país para facilitar los joins en el maestro de facturación

path_core_composicion = resolve_full_table_path(COMPOSICION_COMBOS)
print(f"Writing {COMPOSICION_COMBOS} in {path_core_composicion}")

write_to_datalake(
    composicion_combos_df,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
    full_table_name=COMPOSICION_COMBOS,
    full_table_path=path_core_composicion,
    retention_days=7,
)
