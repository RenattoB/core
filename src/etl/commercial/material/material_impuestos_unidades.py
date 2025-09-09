# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql.window import Window
from src.project import task_init

from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, dbutils, conf, docs = task_init()

# COMMAND ----------

BRONZE_CATALOG = conf.bronze_catalog

# COMMAND ----------

# Leer los datos de la tabla y2330
df = spark.sql(
    f"SELECT CODIGO, DESCRIP, IMPUESTO, UNIDADESXP, KONDM, FECHADATA FROM {BRONZE_CATALOG}.sap_integration.y2330"
)

# Definir una ventana sobre la que realizar la partición por SKU y ordenar por FECHADATA
window_spec = Window.partitionBy("CODIGO").orderBy(F.col("FECHADATA").desc())

# Agregar una columna de ranking para cada SKU basada en FECHADATA
df_ranked = df.withColumn("rank", F.row_number().over(window_spec))

# Filtrar los registros con rank igual a 1 para obtener el SKU más reciente por SKU
material_impuestos_unidades_latest_df = df_ranked.filter(F.col("rank") == 1)

# COMMAND ----------

# seleccion de columnas de
material_impuestos_unidades_df = material_impuestos_unidades_latest_df.select(
    F.col("CODIGO").alias("material_id"),
    F.col("DESCRIP").alias("material_descripcion_txt"),
    F.col("IMPUESTO").alias("impuesto_id"),
    F.col("UNIDADESXP").cast(T.IntegerType()).alias
    ("unidades_por_paquete_val"),
    F.col("KONDM").alias("grupo_material_id"),
).distinct()

# COMMAND ----------

# guardar la tabla

db_name = f"commercial_{conf.env}"
schema_name = "material_public"
table_name = "material_impuestos_unidades"
table_full_name = f"{db_name}.{schema_name}.{table_name}"
full_table_path = resolve_full_table_path(table_full_name)
print(f"Persisting table: {table_full_name}")

# data docs
df_to_persist = docs.apply_databricks_table_metadata(
    material_impuestos_unidades_df, table_full_name
)

write_to_datalake(
    df_to_persist,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
    retention_days=7,
)

docs.alter_databricks_table_metadata(table_full_name)