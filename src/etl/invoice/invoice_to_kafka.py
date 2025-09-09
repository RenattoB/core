# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install git+https://${GITHUB_TOKEN}@github.com/pycolines.git@v0.4

# COMMAND ----------

import pyspark.sql.functions as F
from pycoritas.utils.tz import get_current_date_str
from src.project import task_init
from pycoritas.connectors.kafka import send_kafka_messages
from src.utils.pre_order_history import cast_order_schema

# COMMAND ----------

# Initialize logging and Spark session
spark, dbutils, conf, docs = task_init()

# Configuring variables
INVOICES = conf.silver.tables.invoices
current_date = get_current_date_str()
print(f"Execution date: {current_date}")

# COMMAND ----------

print(f"Loading data from {INVOICES}")

invoices_df = (
    (spark.table(INVOICES))
    .where(F.col("execution_date") == current_date)
    .drop("invoice_date")
    .drop("execution_date")
)

if invoices_df.isEmpty():
    dbutils.notebook.exit("There is no data to process as of now.")

# COMMAND ----------

processed_invoices_df = cast_order_schema(invoices_df)

send_kafka_messages(
    df=processed_invoices_df,
    value_col="pre_order_enrich_json",
    key_col="key",
    topic=conf.kafka.topics.event_pre_history_enrich,
)
