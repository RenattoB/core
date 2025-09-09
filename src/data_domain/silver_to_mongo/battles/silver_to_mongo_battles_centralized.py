# Databricks notebook source

import os
import pyspark.sql.functions as F

from datetime import timedelta
from pycoritas.connectors.mongo_db import delete_many_collection, write_df_to_mongo_optimized
from pycoritas.utils.tz import get_current_date
from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()

SILVER_TABLE_BATTLES_CENTRALIZED = conf.silver.tables.batallas_centralizado
pais_cd = conf.country_cd
min_date_str = (get_current_date() - timedelta(days=3)).strftime("%Y-%m-%d")

battles_centralized_df = spark.read.table(SILVER_TABLE_BATTLES_CENTRALIZED).filter(
    (F.col("pais_cd") == pais_cd.upper())
    & (F.col("fecha_ejecucion_dt") >= min_date_str)
)

max_dt = battles_centralized_df.select(F.max("fecha_ejecucion_dt")).first()[0]

battles_centralized_df = battles_centralized_df.filter(F.col("fecha_ejecucion_dt") == max_dt)

battles_assigned_df = battles_centralized_df.select(
    F.col("ruta_id").alias("externalId"),
    F.col("cliente_id").alias("clientId"),
    F.col("pais_cd").alias("countryCode"),
    F.col("batalla_txt").alias("title"),
    F.col("meta_estrategico_val").alias("goal"),
    F.col("alcance_estrategico_val").alias("current"),
    F.col("priority_portfolio_val").alias("priority"),
    F.col("skuGroup"),
    F.col("isFocus")
)

# Agrupar batallas por clientId y externalId
battles_assigned_mongo_df = battles_assigned_df.groupBy("clientId", "externalId", "countryCode").agg(
    F.collect_set(
        F.struct("title", "goal", "current", "skuGroup", "priority", "isFocus")
    ).alias("battles")
)

# COMMAND ----------
# delete previous existing records of current execution country
delete_many_collection(
    query={"countryCode": pais_cd.upper()},
    db=conf.mongo_di.db,
    collection=conf.mongo_di.batallas_asignadas,
    mongo_uri=os.environ["MONGO_AD_URI"],
)

# append (replacing logic) the latest records of current execution country
print("\nSaving ETL collection...")
write_df_to_mongo_optimized(
    battles_assigned_mongo_df,
    mode="append",
    db=conf.mongo_di.db,
    collection=conf.mongo_di.batallas_asignadas,
    mongo_uri=os.environ["MONGO_AD_URI"],
    new_ids="externalId,clientId",
    max_batch_size="5120"
)