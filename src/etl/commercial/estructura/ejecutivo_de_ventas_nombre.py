# Databricks notebook source
# MAGIC %pip install openpyxl==3.0.10
"""
Este notebook realiza la carga, transformación y persistencia de la información de ejecutivos de ventas,
aplicando correcciones y asignaciones de rutas. Se materializa la tabla final utilizando write_to_datalake,
y se crea una vista RLS (con control de acceso) mediante spark.sql para que quede registrada en el catálogo.

Se centralizan todas las configuraciones y librerías al inicio del notebook.
"""

# COMMAND ----------

# =============================================================================
# Importar Librerías
# =============================================================================
from src.project import task_init
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

import pyspark.sql.functions as F
from pyspark.sql.window import Window
import pyspark.sql.types as T
import pyspark.pandas as ps
import pandas as pd

# COMMAND ----------

# =============================================================================
# Configuración Global
# =============================================================================
spark, dbutils, conf, docs = task_init()

# Variables de entrada y salida, centralizadas al inicio
ruta_asignada              = conf.commercial.tables.ruta_asignada_codigo_vendedor
maestro_cliente            = conf.silver.tables.maestro_clientes_consolidado
bronze_catalog             = conf.bronze_catalog

sap_table_pa001            = f"{bronze_catalog}.sap_integration.pa0001"
sap_table_t513s            = f"{bronze_catalog}.sap_integration.t513s"

# Tablas de salida
tabla_ejecutivo_ventas     = conf.commercial.tables.ejecutivo_ventas_nombre
tabla_ejecutivo_ventas_ampliado     = conf.commercial.tables.ejecutivo_ventas_nombre_ampliado
tabla_rls                  = conf.commercial.tables.matriz_acceso_comercial_ruta_id_rls
vista_rls_full             = conf.commercial.tables.ejecutivo_ventas_nombre_rls

# COMMAND ----------

# =============================================================================
# Función de Lectura de Excel (optimizada para archivos pequeños)
# =============================================================================
def leer_excel_a_spark(ruta: str, hoja: str = None):
    """
    Lee un archivo Excel y lo convierte a DataFrame de Spark mediante pyspark.pandas.
    Para archivos grandes se recomienda el conector spark-excel.
    """
    ps_df = ps.read_excel(ruta, sheet_name=hoja)
    return ps_df.to_spark()

# COMMAND ----------

# =============================================================================
# ETL: Transformación de Datos
# =============================================================================
# --- Cargar y transformar datos de colaboradores (SAP PA001) ---
df_colaboradores = (
    spark.table(sap_table_pa001)
    .select(
        F.col("PERNR").cast(T.LongType()).alias("personal_id"),
        F.initcap(F.col("ENAME")).alias("nombre_ejecutivo_ventas_temp_txt"),
        F.to_date(F.initcap(F.col("BEGDA")), "yyyyMMdd").alias("fecha_inicio_dt"),
        F.to_date(F.initcap(F.col("ENDDA")), "yyyyMMdd").alias("fecha_fin_dt"),
        F.initcap(F.col("STELL")).alias("rol_id")
    )
    .filter((F.col("rol_id") != "00000000") & F.col("rol_id").isNotNull() & (F.col("rol_id") != ""))
)

df_colaboradores = df_colaboradores.groupBy("personal_id", "nombre_ejecutivo_ventas_temp_txt", "rol_id")\
    .agg(F.min("fecha_inicio_dt").alias("fecha_inicio_dt"),
         F.max("fecha_fin_dt").alias("fecha_fin_dt"))

# --- Cargar y transformar funciones operativas (SAP T513S) ---
df_funciones = (
    spark.table(sap_table_t513s)
    .select(
        F.col("STELL").alias("rol_id"),
        F.upper(F.col("STLTX")).alias("rol_txt"),
        F.to_date(F.initcap(F.col("BEGDA")), "yyyyMMdd").alias("fecha_inicio_rol_dt"),
        F.to_date(F.initcap(F.col("ENDDA")), "yyyyMMdd").alias("fecha_fin_rol_dt")
    )
    .distinct()
    .filter(F.col("fecha_inicio_rol_dt").isNotNull() & F.col("fecha_fin_rol_dt").isNotNull())
    .drop("fecha_inicio_rol_dt", "fecha_fin_rol_dt")
)

df_colaboradores = df_colaboradores.join(df_funciones, on="rol_id", how="left")

# --- Cargar asignación de rutas de vendedores ---
df_rutas = (
    spark.table(ruta_asignada)
    .select("personal_id", "ruta_id", "fecha_modificacion_dt", "fecha_inicio_validez_dt", "fecha_fin_validez_dt")
    .filter((F.col("ruta_id") != "0") & F.col("ruta_id").isNotNull() & (F.col("ruta_id") != ""))
)

df_vendedores = df_colaboradores.join(df_rutas, on="personal_id", how="left").distinct()

# --- Cargar información de organización desde el maestro cliente ---
df_organizacion = (
    spark.table(maestro_cliente)
    .select("ruta_id", "organizacion_de_ventas_id", "oficina_de_ventas_id", "oficina_de_ventas_txt",
            "ruta_supervisor_id", "ruta_supervisor_txt", "fecha_creacion_dt")
    .filter((F.col("peticion_borrado_central_flag").isNull()) | (F.col("peticion_borrado_central_flag") == 0))
    .filter(F.col("ruta_id").isNotNull() & F.col("ruta_supervisor_id").isNotNull())
    .drop("peticion_borrado_central_flag")
    .distinct()
)

ventana_fecha = Window.partitionBy("ruta_id").orderBy(F.col("fecha_creacion_dt").desc())
df_organizacion = df_organizacion.withColumn("row", F.row_number().over(ventana_fecha)) \
    .filter(F.col("row") == 1) \
    .drop("fecha_creacion_dt", "row")

df_vendedores = df_vendedores.join(df_organizacion, on="ruta_id", how="left")

# --- Leer archivo Excel de correcciones de nombres ---
ruta_excel = "abfss://dls-data@dls0dat0data0lake.dfs.core.windows.net/bronze/files-ext/correcciones_nombres_ejecutivos/correcion_nombres_ejecutivos.xlsx"
df_nombres_corr = leer_excel_a_spark(ruta=ruta_excel, hoja="nombres")

# --- Unir y corregir nombres de ejecutivos ---
df_vendedores_final = (
    df_vendedores.join(df_nombres_corr, on="ruta_id", how="left")
    .withColumn("nombre_ejecutivo_ventas_txt",
                F.coalesce(F.col("nombre_ejecutivo_corregido"), F.col("nombre_ejecutivo_ventas_temp_txt")))
    .drop("nombre_ejecutivo_ventas_temp_txt", "nombre_ejecutivo_corregido")
)

# --- Seleccionar y ordenar columnas finales ---
df_vendedores_final = df_vendedores_final.select(
    "ruta_id", "personal_id", "nombre_ejecutivo_ventas_txt", "rol_id", "rol_txt",
    "ruta_supervisor_id", "ruta_supervisor_txt", "organizacion_de_ventas_id",
    "oficina_de_ventas_id", "oficina_de_ventas_txt", "fecha_inicio_dt", "fecha_fin_dt",
    "fecha_modificacion_dt", "fecha_inicio_validez_dt", "fecha_fin_validez_dt"
).distinct()

# COMMAND ----------

# =============================================================================
# Persistir Tabla Final Filtrada (original) en Delta utilizando write_to_datalake
# =============================================================================
df_final_con_metadata = docs.apply_databricks_table_metadata(
    df_vendedores_final.filter("ruta_id is not null"), 
    tabla_ejecutivo_ventas
)

write_to_datalake(
    df_final_con_metadata,
    DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true"),
    full_table_name=tabla_ejecutivo_ventas,
    full_table_path=resolve_full_table_path(tabla_ejecutivo_ventas)
)

docs.alter_databricks_table_metadata(tabla_ejecutivo_ventas)

# COMMAND ----------

# =============================================================================
# Creación de la Vista RLS mediante spark.sql
# =============================================================================
# Se crea la vista RLS a partir de la tabla final y la matriz de acceso, utilizando DDL.
view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS
    SELECT t.*
    FROM {tabla_ejecutivo_ventas} t
    INNER JOIN {tabla_rls}
    USING (ruta_id)
"""
rls_view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=vista_rls_full,
    view_docs_name=vista_rls_full
)
spark.sql(rls_view_ddl)

# COMMAND ----------

# =============================================================================
# Persistir Tabla Final Ampliada en Delta utilizando write_to_datalake
# =============================================================================

write_to_datalake(
    df_vendedores_final,
    DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true"),
    full_table_name=tabla_ejecutivo_ventas_ampliado,
    full_table_path=resolve_full_table_path(tabla_ejecutivo_ventas_ampliado)
)

# COMMAND ----------

print("Proceso ETL completado de forma permanente y optimizada.")
