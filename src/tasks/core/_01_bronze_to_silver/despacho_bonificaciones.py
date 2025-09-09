# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

"""Data sync (Mongo layer -> Silver layer)."""

# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
from src.utils.language import get_language_column
from src.project import task_init
from pyspark.sql.window import Window
from pycoritas.utils.tz import get_current_date
from pycoritas.orchestration.databricks import (
    resolve_full_table_path,
    resolve_multi_region_obj_name,
)

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
SILVER_HISTORIC_BONUS = conf.silver.tables.historic_bonus
MAESTRO_MATERIALES = conf.silver.tables.maestro_materiales
MAESTRO_CLIENTES = conf.silver.tables.maestro_clientes
COUNTRY = conf.country_cd.upper()

CURRENT_DATE = get_current_date().strftime("%Y%m%d")
    
# COMMAND ----------
y2362 = (
    spark.read.table(f"{BRONZE_CATALOG}.sap_ecc.y2362")
    .filter(
        (F.col("LAND1") == COUNTRY)
        & (F.col("FECHDATA") == CURRENT_DATE)
    )
    .select(
        F.col("LAND1").alias("pais_cd"),
        F.to_date(F.col("FECHDATA"), "yyyyMMdd").alias("entrega_dt"),
        F.to_date(F.col("ERDAT"), "yyyyMMdd").alias("transporte_dt"),
        F.col("TKNUM").alias("transporte_id"),
        F.col("VBELN").alias("entrega_id"),
        F.col("KUNNR").alias("cliente_id"),
        F.col("ROUTE").alias("ruta_entrega_id"),
        F.col("SHTYP").alias("tipo_transporte_cd"),
        F.col("LFART").alias("tipo_entrega_cd"),
        F.col("TPRFO").cast(T.IntegerType()).alias("orden_entrega_val"),
        F.col("VBELNVF").alias("pedido_genera_bonus_id"),
    )
).distinct()

y2363 = (
    spark.read.table(f"{BRONZE_CATALOG}.sap_ecc.y2363")
    .filter(
        (F.col("LAND1") == COUNTRY)
        & (F.col("FECHDATA") == CURRENT_DATE)
    )
    .select(
        F.col("MATNR").alias("material_id"),
        F.col("TKNUM").alias("transporte_id"),
        F.col("VBELN").alias("entrega_id"),
        F.col("POSNR").alias("posicion_en_factura_val"),
        F.col("VBELV").alias("documento_ventas_id"),
        F.col("LFIMG").cast(T.DecimalType(10, 1)).alias("unidades_qty"),
        F.col("VRKME").alias("unidad_medida_cd"),
        F.col("BWART").alias("clase_movimiento_cd"),
        F.col("ABRVW").alias("utilizacion_id"),
    )
).distinct()

# COMMAND ----------
lg_material_txt = get_language_column(base_column="material_txt")

maestro_materiales = (
    spark.read.table(MAESTRO_MATERIALES)
    .select(F.col("material_id"), F.col(lg_material_txt).alias("material_txt"))
    .distinct()
)

maestro_clientes = (
    spark.read.table(MAESTRO_CLIENTES)
    .select(
        F.col("cliente_id"),
        F.col("longitud_val").alias("longitud_programada"),
        F.col("latitud_val").alias("latitud_programada"),
        F.col("oficina_de_ventas_id").alias("oficina_de_ventas_id"),
        F.col("ruta_id").alias("ruta_preventa_id"),
    )
    .distinct()
)

# Calculate the maximum date
max_date_df = y2362.agg(F.max("entrega_dt").alias("entrega_dt"))

latest_transport_window = Window.partitionBy("ruta_entrega_id").orderBy(
    F.desc("transporte_dt")
)

latest_transport_df = (
    y2362.join(max_date_df, on="entrega_dt")
    .select(
        F.col("transporte_dt"),
        F.col("transporte_id"),
        F.col("ruta_entrega_id"),
    )
    .distinct()
)

latest_transport_df = (
    latest_transport_df.select(
        "*", F.rank().over(latest_transport_window).alias("row_rank")
    )
    .filter("row_rank == 1")
    .drop("row_rank")
)

# COMMAND ----------
despacho_bonificaciones = (
    y2362.join(y2363, on=["transporte_id", "entrega_id"])
    .join(maestro_materiales, on="material_id")
    .join(latest_transport_df, on=["ruta_entrega_id", "transporte_id", "transporte_dt"])
    .join(maestro_clientes, on=["cliente_id"], how="left")
)


# COMMAND ----------
# Configuración para la tabla histórica
full_table_name_historic = resolve_multi_region_obj_name(SILVER_HISTORIC_BONUS)
full_table_path_historic = resolve_full_table_path(full_table_name_historic)

print(f"Persisting {full_table_name_historic} on \n{full_table_path_historic}.")

(
    despacho_bonificaciones.write.mode("overwrite")
    .partitionBy("entrega_dt")
    .option("mergeSchema", "true")
    .option("partitionOverwriteMode", "dynamic")
    .option("path", full_table_path_historic)
    .saveAsTable(full_table_name_historic)
)
