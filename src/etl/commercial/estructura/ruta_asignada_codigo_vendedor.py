# Databricks notebook source

"""
Este notebook extrae los campos necesarios desde el archivo (tabla) Bronze "sap_ecc.pa9009"
para su posterior mapeo contra otras tablas.
La tabla resultante se materializa en formato Delta utilizando write (junto con docs),
quedando registrada de forma permanente en el catálogo.
"""

# COMMAND ----------

# =============================================================================
# Importar Librerías y Configuración Global
# =============================================================================
from src.project import task_init
import pyspark.sql.functions as F
import pyspark.sql.types as T

from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# Inicialización del entorno y carga de configuraciones
spark, dbutils, conf, docs = task_init()

# Variables de configuración centralizadas
table_full_name = conf.commercial.tables.ruta_asignada_codigo_vendedor

bronze_catalog = conf.bronze_catalog
print(bronze_catalog)
sap_table_pa9009  = f"{bronze_catalog}.sap_integration.pa9009"
# COMMAND ----------

# =============================================================================
# Lectura y Transformación de Datos desde Bronze (usando PySpark)
# =============================================================================
# Se accede a la tabla Bronze "sap_ecc.pa9009" y se seleccionan sólo los campos necesarios,
# aplicando los castings y conversiones de fecha requeridos.
datos_personal_df = (
    spark.table(sap_table_pa9009)
    .select(
        F.col("PERNR").cast(T.LongType()).alias("personal_id"),
        F.to_date(F.col("ENDDA"), "yyyyMMdd").alias("fecha_fin_validez_dt"),
        F.to_date(F.col("BEGDA"), "yyyyMMdd").alias("fecha_inicio_validez_dt"),
        F.to_date(F.col("AEDTM"), "yyyyMMdd").alias("fecha_modificacion_dt"),
        F.col("UNAME").cast(T.StringType()).alias("responsable_modificacion_txt"),
        F.col("ZHR_RUTA").cast(T.StringType()).alias("ruta_id")
    )
)

# COMMAND ----------

# =============================================================================
# Persistir la Tabla en Delta con write (materialización permanente)
# =============================================================================
# Se aplica la metadata a la tabla utilizando docs y se escribe la tabla en formato Delta en el Data Lake.

df_to_persist = docs.apply_databricks_table_metadata(datos_personal_df, table_full_name)

write_to_datalake(
    df_to_persist,
    DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true"),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name)
)

docs.alter_databricks_table_metadata(table_full_name)
