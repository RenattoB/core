# Databricks notebook source
# MAGIC %sh

# COMMAND ----------

import pyspark.sql.functions as F
from src.project import task_init
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake

spark, _, conf, _ = task_init()

BRONZE_CATALOG = conf.bronze_catalog
SILVER_MOTIVOS_MPT = conf.silver.tables.motivos_mpt

y0380_table = f"{BRONZE_CATALOG}.sap_integration.y0380"
mara_table = f"{BRONZE_CATALOG}.sap_integration.mara"
zdsd_ctt_reason_table = f"{BRONZE_CATALOG}.sap_integration.zdsd_ctt_reason"
sl_tcstamap_table = f"{BRONZE_CATALOG}.sap_integration.sl_tcstamap"

# COMMAND ----------

df_y0380 = (
    spark.table(y0380_table)
         .select(
             F.col("VKBUR").alias("sales_office"),
             F.col("MATKL").alias("article_group"),
             F.col("REASON").alias("reason"),
         )
)

df_mara = (
    spark.table(mara_table)
         .select(
             F.col("MATKL").alias("article_group"),
             F.col("MATNR").alias("material"),
         )
)

df_reason = (
    spark.table(zdsd_ctt_reason_table)
         .select(
             F.col("REASON").alias("reason"),
             F.col("CSTATYPE").alias("operation_type"),
             F.col("SL_TYP").alias("sl_type"),
         )
)

df_tcstamap = (
    spark.table(sl_tcstamap_table)
         .select(
             F.col("CSTATYPE").alias("operation_type"),
             F.col("SL_TYP").alias("sl_type"),
             F.col("AUART").alias("doc_type"),
         )
)

# COMMAND ----------

df_motives = (
    df_y0380
      .join(F.broadcast(df_mara), "article_group")
      .join(F.broadcast(df_reason), "reason")
      .join(df_tcstamap, ["operation_type","sl_type"])
      .filter(
          (
              (F.col("sl_type") == "PV") &
              (~F.col("sales_office").startswith("JO"))
          ) |
          (
              (F.col("sl_type") == "PP") &
              (F.col("sales_office").startswith("JO"))
          )
      )
      .select(
          # Este casteo y alias ocurria en el siguiente task
          # Buscandor referencias solo este ETL usa la tabla, así que casteo inmediatamente a la estructura deseada
          "sales_office", "article_group", "reason",
          "material",     "operation_type", "doc_type",
      )
      .distinct()
)

# COMMAND ----------

if not df_motives.rdd.isEmpty():
    write_to_datalake(
        df_motives,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
        ),
        full_table_name=SILVER_MOTIVOS_MPT,
        full_table_path=resolve_full_table_path(SILVER_MOTIVOS_MPT),
        retention_days=7,
    )
else:
    print("No data to persist")

