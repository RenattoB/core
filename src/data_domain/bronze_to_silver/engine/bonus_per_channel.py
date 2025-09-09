# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------
"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import logging
import pyspark.sql.functions as F
from pyspark.sql.window import Window

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.tz import get_current_date
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.project import task_init

log = logging.getLogger(__name__)

spark, _, conf, docs = task_init()

country_cd = conf.country_cd
bonus_per_country = f"{conf.silver.tables.bonus_centralizado}_{country_cd}"
bonus_per_country_channel = f"{conf.silver.tables.bonus_centralizado_por_canal}_{country_cd}"

# COMMAND ----------

bonus_df = spark.read.table(bonus_per_country)

bonus_xsales_df = bonus_df.filter(F.col('canal_de_ventas_txt') == 'BONIFICACION_TOTAL')

bonus_b2b_df = bonus_df.filter(F.col('canal_de_ventas_txt') == 'pepsichat')

bonus_b2b_df = bonus_b2b_df.unionByName(
    bonus_xsales_df.join(bonus_b2b_df, on=['cliente_id', 'sku', 'ruta_id', 'canal_de_ventas_txt'], how='left_anti')
).withColumn('channel', F.lit('b2b'))

# Define la ventana para clasificar por cliente_id, sku y ruta_id
window_spec = Window.partitionBy('cliente_id', 'sku', 'ruta_id').orderBy(
    F.when(F.col('canal_de_ventas_txt') == 'pepsichat', 0).otherwise(1)
)

bonus_b2b_df_ranked = bonus_b2b_df.withColumn('rank', F.rank().over(window_spec))

bonus_b2b_df_final = bonus_b2b_df_ranked.filter(F.col('rank') == 1).drop('rank')

bonus_xsales_df = bonus_df.filter(F.col('canal_de_ventas_txt') == 'BONIFICACION_TOTAL').withColumn('channel', F.lit('xsales'))

bonus_per_channel_df = bonus_b2b_df_final.unionByName(bonus_xsales_df)

# COMMAND ----------

write_to_datalake(
    bonus_per_channel_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd", "ruta_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=bonus_per_country_channel,
    full_table_path=resolve_full_table_path(bonus_per_country_channel),
    retention_days=7,
)
