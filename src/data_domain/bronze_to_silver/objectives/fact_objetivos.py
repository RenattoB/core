# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F
from src.project import task_init
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake

spark, _, conf, _ = task_init()

BRONZE_CATALOG = conf.bronze_catalog
SILVER_OBJ = conf.silver.tables.maestro_objetivos

y2061_table = f"{BRONZE_CATALOG}.sap_integration.y2061"

# COMMAND ----------
y2061_df = spark.table(y2061_table).select(
    F.col("YUSER"),
    F.col("DATUM"),
    F.col("TIME"),
    F.col("POSNR"),
    F.col("BUKRS"),
    F.col("REGION"),
    F.col("VKBUR"),
    F.col("VKGRP"),
    F.col("BZIRK"),
    F.col("KVGR2"),
    F.col("KVGR4"),
    F.col("TMBEBIDAS"),
    F.col("BRSCH"),
    F.col("KUNAG"),
    F.col("YMONTH"),
    F.col("YYEAR"),
    F.col("COD_ADIC1"),
    F.col("CODCATBELIV"),
    F.col("COD_TIPO"),
    F.col("COD_SEGMENTO"),
    F.col("COD_MAT_ENV"),
    F.col("COD_TAMANIO"),
    F.col("COD_EMPAQUE"),
    F.col("COD_CATFRAN"),
    F.col("COD_MAR"),
    F.col("COD_EXT"),
    F.col("COD_SABOR"),
    F.col("MATNR"),
    F.col("NETWR"),
    F.col("CORRELATIVO"),
    F.col("SUBCATEGORIA"),
    F.col("HEREDAR"),
    F.col("COD_OBJ")
)

# COMMAND ----------

path_maestro_objetivos = resolve_full_table_path(SILVER_OBJ)
print(f"Writing {SILVER_OBJ} in {path_maestro_objetivos}")

write_to_datalake(
    y2061_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
     ),
    full_table_name=SILVER_OBJ,
    full_table_path=path_maestro_objetivos,
    retention_days=7,
)

# COMMAND ----------
# Optimizando para lectura
spark.sql(f"""
    OPTIMIZE {SILVER_OBJ}
    ZORDER BY (CORRELATIVO, BZIRK, VKGRP)
""")

