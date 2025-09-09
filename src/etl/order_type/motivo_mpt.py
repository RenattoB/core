# Databricks notebook source
# MAGIC %sh

# COMMAND ----------

import os
from src.project import task_init
from pycoritas.connectors.mongo_db import delete_many_collection, write_df_to_mongo

spark, _, conf, _ = task_init()

SILVER_MOTIVO_MPT = conf.silver.tables.motivos_mpt
MONGO_DB = conf.mongo_di.db
MONGO_COLLECTION = conf.mongo_di.item_group_config
MONGO_URI = os.environ["MONGO_AD_URI"]

df_mpt = spark.table(SILVER_MOTIVO_MPT)
# COMMAND ----------

if not df_mpt.isEmpty():

    delete_many_collection(
        {},
        MONGO_DB,
        MONGO_COLLECTION,
        MONGO_URI
    )

    write_df_to_mongo(
        df_mpt,
        mode="append",
        db=MONGO_DB,
        collection=MONGO_COLLECTION,
        mongo_uri=MONGO_URI,
    )

else:
    print("No data to save in Mongo")
