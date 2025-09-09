# Databricks notebook source

# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init

spark, dbutils, conf, docs = task_init()

# COMMAND ----------

# --- Lectura de tabla Bronze ---
DSD_VC_VL = conf.bronze.tables.dsd_vc_vl
LISTA_VISITAS = conf.commercial.tables.lista_visitas
LISTA_VISITAS_RLS = conf.commercial.tables.lista_visitas_rls
df = spark.table(DSD_VC_VL)
# COMMAND ----------

# --- Casteo y Renombramiento de Columnas ---
db_date_format = "yyyyMMdd"

df = df.filter(F.col("EXDAT") == F.date_format(F.current_date(), db_date_format))

df_silver = df.select(
    F.regexp_replace(F.col("VLID"), r"^[0]*", "").cast(T.LongType()).alias("lista_visita_cd"),
    F.regexp_replace(F.col("VLPOS"), r"^[0]*", "").cast(T.IntegerType()).alias("lista_visita_posicion_valicion_val"),
    F.regexp_replace(F.col("VPID"), r"^[0]*", "").cast(T.LongType()).alias("plan_visita_cd"),
    F.col("VPTYP").cast(T.StringType()).alias("tipo_plan_visita_cd"),
    F.col("TRUCK").cast(T.StringType()).alias("vehiculo"),
    F.col("STIMEZONE").cast(T.StringType()).alias("time_zone"),
    F.col("DRIVER1").cast(T.StringType()).alias("conductor_1"),
    F.col("ROUTE").cast(T.StringType()).alias("ruta_id"),
    F.col("AUTH").cast(T.StringType()).alias("grupo_visita_cd"),
    F.to_date(F.col("EXDAT"), db_date_format).cast("date").alias("fecha_ejecucion_dt"),
    F.to_date(F.col("EXDAT1"), db_date_format).cast("date").alias("fecha_ejecucion_original_dt"),
    F.to_date(F.col("ERDAT"), db_date_format).cast("date").alias("fecha_creacion_dt"),
    F.date_format(F.to_timestamp(F.col("ERZET"), "HHmmss"), "HH:mm:ss").alias("hora_entrada_ts"),
    F.lpad(F.col("KUNNR").cast(T.StringType()), 10, "0").alias("cliente_id"),
    F.col("SALES_ORG").cast(T.StringType()).alias("organizacion_de_ventas_id"),
    F.when(F.col("INACTIV").cast(T.StringType()) == "X", F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()).alias("inactive_flag"),
    F.when(F.col("XLOCK").cast(T.StringType()) == "X", F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()).alias("lock_due_to_transport_link_flag"),
    F.col("DIST_CHANNEL").cast(T.StringType()).alias("canal_de_distribucion_cd"),
    F.col("DIVISION").cast(T.StringType()).alias("sector_cd"),
)

# COMMAND ----------

# --- Escritura en la tabla ---

write_to_datalake(
    df_silver,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("fecha_ejecucion_dt")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=LISTA_VISITAS,
    full_table_path=resolve_full_table_path(LISTA_VISITAS),
)

# COMMAND ----------

table_full_name = LISTA_VISITAS
rls_view_full_name = LISTA_VISITAS_RLS

view_ddl_template = f"""
CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}}
AS
SELECT
    t.*
FROM {table_full_name} AS t
INNER JOIN silver_{conf.env}.cbc_master_rls.maestro_clientes_unicos_rls AS cli
    USING (cliente_id)
"""

rls_view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=rls_view_full_name,
    must_exist=False,
)

spark.sql(rls_view_ddl)