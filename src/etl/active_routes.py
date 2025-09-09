# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import os
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pycoritas.connectors.mongo_db import write_df_to_mongo

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
country_cd = conf.country_cd

SILVER_TABLE_ACTIVE_ROUTES = conf.silver.tables.active_routes


# COMMAND ----------

active_routes_mongo_df = (
    spark.table(SILVER_TABLE_ACTIVE_ROUTES).
    select(F.col("ruta_id").cast("int").alias("route"),
           F.lit("").alias("description"),
           F.col("conductor_id").alias("driver"),
           F.lit("").alias("vlist"),
           F.col("organizacion_de_ventas_id").alias("organization"),
           F.col("canal_de_ventas_txt").alias("channel"),
           F.col("sector_de_ventas_txt").alias("division"),
           F.lit("").alias("date_exec"),
           F.col("oficina_de_ventas_id").alias("office"),
           F.current_timestamp().cast(T.TimestampType()).alias("created_at"),)
    .distinct()
)
# COMMAND ----------
write_df_to_mongo(
    active_routes_mongo_df,
    "append",
    conf.mongo_dm.db,
    conf.mongo_dm.maestro_rutas,
    os.environ["MONGO_AD_URI"],
)
