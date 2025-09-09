# Databricks notebook source
# COMMAND ----------
import os

import pyspark.sql.functions as F

from src.project import task_init
from pycoritas.connectors.mongo_db import write_df_to_mongo

# COMMAND ----------
spark, _, conf, docs = task_init()

TABLE_CLIENT_PROFILING_TEMPORAL = conf.silver.tables.client_profiling_temporal

# Dónde se escribirá la data (DM y backoffice)
MONGO_DM_DB = conf.mongo_dm.db
MONGO_DM_COLLECTION = conf.mongo_dm.client_profiling
MONGO_BACKOFFICE_DB = conf.mongo_backoffice.db
MONGO_BACKOFFICE_COLLECTION = conf.mongo_backoffice.client_profiling

# COMMAND ----------
df_temp = spark.read.table(TABLE_CLIENT_PROFILING_TEMPORAL)

df_temp = (
    df_temp.select(
        F.col("mongo_id"),
        F.col("perfil_cd").alias("profile"),
        "total_clients",
        F.current_timestamp().alias("last_process"),
        F.lit("PROCESSED").alias("status"),
    )
    .withColumn("_id", F.concat(F.lit("{ '$oid' : '"), F.col("mongo_id"), F.lit("' }")))
    .drop("mongo_id")
)

# COMMAND ----------
# Escribimos en data-master (mongo_dm)
write_df_to_mongo(
    df_temp,
    "append",
    MONGO_DM_DB,
    MONGO_DM_COLLECTION,
    os.environ["MONGO_AD_URI"],
    "_id",
    convert_json=True,
)

# Escribimos en backoffice
write_df_to_mongo(
    df_temp,
    "append",
    MONGO_BACKOFFICE_DB,
    MONGO_BACKOFFICE_COLLECTION,
    os.environ["MONGO_AD_URI"],
    "_id",
    convert_json=True,
)