# Databricks notebook source
# MAGIC %sh

# COMMAND ----------

import os
from src.project import task_init
from pycoritas.connectors.mongo_db import delete_many_collection, write_df_to_mongo

spark, _, conf, _ = task_init()

SILVER_MOTIVO_PEDIDOS = conf.silver.tables.motivos_pedido
MONGO_DB   = conf.mongo_di.db
MONGO_COLL = conf.mongo_di.order_reason_config
MONGO_URI  = os.environ["MONGO_AD_URI"]

df_motives = spark.read.table(SILVER_MOTIVO_PEDIDOS)
# COMMAND ----------

if not df_motives.isEmpty():

    delete_many_collection(
        {},
        MONGO_DB,
        MONGO_COLL,
        MONGO_URI
    )

    write_df_to_mongo(
        df_motives,
        mode="append",
        db=MONGO_DB,
        collection=MONGO_COLL,
        mongo_uri=MONGO_URI,
    )
else:
    print("No data to save in Mongo")

