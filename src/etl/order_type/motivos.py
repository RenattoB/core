# Databricks notebook source
# MAGIC %sh

# COMMAND ----------

import os
import pyspark.sql.functions as F
from src.project import task_init
from pycoritas.connectors.mongo_db import delete_many_collection, write_df_to_mongo

spark, _, conf, _ = task_init()

BRONZE_RAZONES_PEDIDO = conf.bronze.tables.config_motivos
MONGO_DB   = conf.mongo_di.db
MONGO_COLL = conf.mongo_di.reason_config
MONGO_URI  = os.environ["MONGO_AD_URI"]

df_motives = (
    spark.table(BRONZE_RAZONES_PEDIDO)
    .select(
        F.upper("motivo_txt").alias("reason"),
        F.upper("tipo").alias("reasonType"),
    )
    .distinct()
)

df_ready = (
    df_motives
      .groupBy("reasonType")
      .agg(
          F.array_distinct(F.collect_list(F.struct("reason"))).alias("reasons")
      )
)

# COMMAND ----------

if not df_ready.isEmpty():

    delete_many_collection(
        {},
        MONGO_DB,
        MONGO_COLL,
        MONGO_URI
    )

    write_df_to_mongo(
        df_ready,
        mode="append",
        db=MONGO_DB,
        collection=MONGO_COLL,
        mongo_uri=MONGO_URI,
        new_ids="reasonType",
    )
else:
    print("No data to save in Mongo")

