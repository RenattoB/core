# Databricks notebook source

"""
Este notebook procesa el histórico de ejecutivos de ventas, filtrando los registros vigentes
según las fechas, y seleccionando el registro más reciente por cada "ruta_id" mediante el API de PySpark.
La tabla resultante se escribe en formato Delta de forma permanente usando write (sin utilizar spark.sql),
y se crea una vista RLS (con control de acceso) mediante DDL con spark.sql().
"""

# COMMAND ----------

# =============================================================================
# Importar Librerías y Configuración Global
# =============================================================================
from src.project import task_init
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# Inicialización del entorno
spark, dbutils, conf, docs = task_init()

# Definición de variables de entrada y salida
tabla_ejecutivo_ventas = conf.commercial.tables.ejecutivo_ventas_nombre
tabla_ejecutivo_ventas_latest = conf.commercial.tables.ejecutivo_ventas_nombre_latest
matriz_acceso_rls = conf.commercial.tables.matriz_acceso_comercial_ruta_id_rls
vista_rls_full = conf.commercial.tables.ejecutivo_ventas_nombre_latest_rls

# COMMAND ----------

# =============================================================================
# Lectura y Filtrado del Histórico de Ejecutivos de Ventas
# =============================================================================
ejecutivos_df = (
    spark.table(tabla_ejecutivo_ventas)
    .filter(
        (F.col("fecha_inicio_dt") <= F.current_date()) &
        (F.col("fecha_fin_dt")   >= F.current_date()) &
        (F.col("fecha_inicio_validez_dt") <= F.current_date()) &
        (F.col("fecha_fin_validez_dt")   >= F.current_date())
    )
)

# COMMAND ----------

# =============================================================================
# Seleccionar el Registro Más Reciente por "ruta_id"
# =============================================================================
ventana = Window.partitionBy("ruta_id")\
                .orderBy(F.col("fecha_modificacion_dt").desc(),
                         F.col("fecha_inicio_validez_dt").desc())

ejecutivos_latest_df = (
    ejecutivos_df.withColumn("row", F.row_number().over(ventana))
    .filter(F.col("row") == 1)
    .drop("row")
)

# COMMAND ----------

# =============================================================================
# Persistir la Tabla Final en Delta (sin usar spark.sql)
# =============================================================================
# Se actualizan los metadatos y se escribe la tabla en formato Delta de forma permanente.
table_path = resolve_full_table_path(tabla_ejecutivo_ventas_latest)
df_con_metadata = docs.apply_databricks_table_metadata(ejecutivos_latest_df, tabla_ejecutivo_ventas_latest)

write_to_datalake(
    df_con_metadata,
    DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true"),
    full_table_name=tabla_ejecutivo_ventas_latest,
    full_table_path=resolve_full_table_path(tabla_ejecutivo_ventas_latest)
)

docs.alter_databricks_table_metadata(tabla_ejecutivo_ventas_latest)

# COMMAND ----------

# =============================================================================
# Crear la Vista RLS mediante spark.sql() (vista permanente)
# =============================================================================
print("Creating RLS view:", vista_rls_full)

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS
    SELECT t.*
    FROM {tabla_ejecutivo_ventas_latest} t
    INNER JOIN {matriz_acceso_rls}
    USING (ruta_id)
"""

rls_view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=vista_rls_full,
)

spark.sql(rls_view_ddl)

# COMMAND ----------

print("Proceso ETL completado de forma permanente y optimizada.")
