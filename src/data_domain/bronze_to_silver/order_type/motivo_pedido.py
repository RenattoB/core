# Databricks notebook source
# MAGIC %sh

# COMMAND ----------
from pyspark.sql import functions as F
from src.project import task_init
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

BRONZE_CATALOG = conf.bronze_catalog
SILVER_MOTIVO_PEDIDOS = conf.silver.tables.motivos_pedido

y2202_table = f"{BRONZE_CATALOG}.sap_integration.y2202"
zdsd_ctt_reason_table = f"{BRONZE_CATALOG}.sap_integration.zdsd_ctt_reason"
sl_tcstamap_table = f"{BRONZE_CATALOG}.sap_integration.sl_tcstamap"

# COMMAND ----------

df_y2202  = (
    spark.table(y2202_table)
    .select(
        F.col("TIPO_PEDIDO").cast("string").alias("order_type"),
        F.col("TRANSACCIONTYPE").cast("string").alias("transaction_type"),
        F.col("SALES_ORG").cast("string").alias("sales_organization"),
        F.col("RETURNREASON").cast("string").alias("order_reason"),
        F.col("REASON").alias("reason"),
        F.col("PROCESO").cast("string").alias("sales_process"),
    )
)

df_reason = (
    spark.table(zdsd_ctt_reason_table)
    .select(
        F.col("REASON").alias("reason"),
        F.col("CSTATYPE").cast("string").alias("operation_type"),
        F.col("SL_TYP").alias("sl_type"),
    )
)

df_tcstamap = (
    spark.table(sl_tcstamap_table)
    .select(
        F.col("CSTATYPE").cast("string").alias("operation_type"),
        F.col("SL_TYP").alias("sl_type"),
        F.col("AUART").cast("string").alias("doc_type"),
    )
)

# COMMAND ----------

df_motives = (
    df_y2202
      .join(F.broadcast(df_reason),  "reason")
      .join(F.broadcast(df_tcstamap),["operation_type","sl_type"])
      .filter(
          ( (F.col("sl_type") == "PV") & (~F.col("sales_organization").startswith("JV")) )
        | ( (F.col("sl_type") == "PP") & ( F.col("sales_organization").startswith("JV")) )
      )
      .select(
          "order_type","transaction_type","sales_organization",
          "order_reason","sales_process","operation_type","doc_type"
      )
      .distinct()
)

# COMMAND ----------

if not df_motives.isEmpty():
    write_to_datalake(
        df_motives,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
        ),
        full_table_name=SILVER_MOTIVO_PEDIDOS,
        full_table_path=resolve_full_table_path(SILVER_MOTIVO_PEDIDOS),
        retention_days=7,
    )
else:
    print("No data to persist")

