# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install git+https://${GITHUB_TOKEN}@github.com/pycolines.git@v0.4

# COMMAND ----------

import os

import pyspark.sql.functions as F
from pycoritas.connectors.mongo_db import write_df_to_mongo
from pycoritas.utils.tz import get_current_date_str
from src.project import task_init

# COMMAND ----------

# Initialize logging and Spark session
spark, dbutils, conf, docs = task_init()


# Configuring variables
INVOICES = conf.silver.tables.invoices

execution_date = get_current_date_str()
print(f"Execution date: {execution_date}")

# COMMAND ----------

print(f"Loading data from {INVOICES}")

invoices_df = (
    (spark.table(INVOICES))
    .where(F.col("execution_date") == execution_date)
    .drop("invoice_date")
    .drop("_id")
    .drop("execution_date")
)

if invoices_df.isEmpty():
    dbutils.notebook.exit("No invoice data to process.")

# COMMAND ----------

invoice_pk = [
    "client_id",
    "invoice",
    "message_unique_id",
    "sales_document",
]

write_df_to_mongo(
    invoices_df,
    "append",
    conf.mongo_or.db,
    conf.mongo_or.pre_order_history,
    os.environ["MONGO_AD_URI"],
    ",".join(invoice_pk),
)
