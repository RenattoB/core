# Databricks notebook source
# MAGIC %sh

# COMMAND ----------
import json
import os
from datetime import timedelta

import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.connectors.mongo_db import read_df_from_mongo
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.tz import get_current_date
from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

MONGO_URI = os.environ["MONGO_AD_URI"]
MONGO_ORDERS_DB = conf.mongo_or.db
MONGO_ORDER_HISTORY = conf.mongo_or.pre_order_history

INVOICES_MONGO = conf.silver.tables.invoices_mongo

# COMMAND ----------
# This logic is added in order to facilitate the process of reprocessing old data
# in case something fails and we requiere to load data manually
max_date = get_current_date() - timedelta(days=1)
max_date_str = max_date.strftime("%Y-%m-%d")

min_date_str = (
    (max_date - timedelta(days=7)).strftime("%Y-%m-%d")
    if conf.invoice_min_date_str == ""
    else conf.invoice_min_date_str
)

print(f"Extracting data from: {min_date_str}-{max_date_str}")

# COMMAND ----------
mongo_pipeline = [
    {
        "$match": {
            "$and": [
                {"country": conf.country_cd.upper()}, # indexes may affect this match
                {"invoice": {"$ne": None}},
                {"delivery_date": {"$gte": min_date_str}},
                {"delivery_date": {"$lte": max_date_str}},
            ]
        }
    }
]

df_pre_order_history = read_df_from_mongo(
    MONGO_ORDERS_DB, MONGO_ORDER_HISTORY, MONGO_URI, pipeline=json.dumps(mongo_pipeline)
)

df_pre_order_history = df_pre_order_history.withColumn(
    "items", F.expr("array_union(items, coalesce(refused_items, array()))")
)

# COMMAND ----------

write_to_datalake(
    df_pre_order_history,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
    full_table_name=INVOICES_MONGO,
    full_table_path=resolve_full_table_path(INVOICES_MONGO),
    retention_days=7,
)
