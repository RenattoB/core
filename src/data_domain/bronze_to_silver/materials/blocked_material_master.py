# Databricks notebook source
# COMMAND ----------
import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.tz import get_current_date
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init
from src.utils.locals import infer_country

# COMMAND ----------

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
BLOCKED_MATERIAL_MASTER = conf.silver.tables.maestro_materiales_bloqueo

country_cd = conf.country_cd.upper()
current_date = get_current_date()

# COMMAND ----------
zdsd_matnrnot_table = f"{BRONZE_CATALOG}.sap_integration.zdsd_matnrnot"
y1112_table = f"{BRONZE_CATALOG}.sap_integration.y1112"

product_availability = (
    spark.read.table(zdsd_matnrnot_table)
    .filter(F.col("FECHA_VALIDEZ") >= current_date.strftime('%Y-%m-%d'))
    .select(
        F.col("MATNR").alias("material_id"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
    )
    .distinct()
)

product_commercial_blockage = (
    spark.read.table(y1112_table)
    .where(
        f"FEINI <= {current_date.strftime('%Y%m%d')} AND FEFIN >= {current_date.strftime('%Y%m%d')}"
    )
    .select(
        F.col("MATNR").alias("material_id"),
        F.col("MOTIVO").alias("motivo_bloqueo_id"),
        F.col("DESCRI").alias("motivo_bloqueo_txt"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
        F.to_date(F.col("FEINI"), "yyyyMMdd").alias("fecha_inicio_bloqueo_dt"),
        F.to_date(F.col("FEFIN"), "yyyyMMdd").alias("fecha_fin_bloqueo_dt"),
    )
)

manrot = product_availability.alias("manrot")
y1112 = product_commercial_blockage.alias("y1112")

blocked_materials_master = manrot.join(
    y1112, on=["material_id", "oficina_de_ventas_id"], how="full_outer"
).select(
    F.lit("CBC").alias("empresa_id"),
    F.lit("SAP_ECC").alias("fuente"),
    F.coalesce(F.col("manrot.material_id"), F.col("y1112.material_id")).alias(
        "material_id"
    ),
    F.coalesce(
        F.col("manrot.oficina_de_ventas_id"), F.col("y1112.oficina_de_ventas_id")
    ).alias("oficina_de_ventas_id"),
    F.coalesce(F.col("y1112.motivo_bloqueo_id"), F.lit("99")).alias(
        "motivo_bloqueo_id"
    ),
    F.coalesce(F.col("y1112.motivo_bloqueo_txt"), F.lit("bloqueo_agencia")).alias(
        "motivo_bloqueo_txt"
    ),
    F.lit(current_date).alias("fecha_validez_dt"),
    F.lit(current_date).alias("fecha_actualizacion_dt"),
)

blocked_materials_master = infer_country(
    blocked_materials_master, "oficina_de_ventas_id"
)


# COMMAND ----------

table_path = resolve_full_table_path(BLOCKED_MATERIAL_MASTER)
write_to_datalake(
    blocked_materials_master,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
    full_table_name=BLOCKED_MATERIAL_MASTER,
    full_table_path=table_path,
    retention_days=7,
)
