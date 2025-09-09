# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F

from src.project import task_init
from src.utils.logging_config import get_logger

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.tz import get_current_date_str
from pycoritas.orchestration.databricks import resolve_multi_region_obj_name, resolve_full_table_path
# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# tablas de entrada 
SILVER_INDICADORES_RN = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn)
SILVER_WELLINGTON = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_wellington_file)

# tabla de salida
silver_wellington_table = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_wellington)

fecha_ejecucion_dt =get_current_date_str()

# COMMAND ----------
# esto lo uso para completar la parte de wellington full
df_equipofrio = spark.table(
    SILVER_INDICADORES_RN
).where(F.col("fecha_ejecucion_dt") == fecha_ejecucion_dt)

df_wellington = spark.table(
    SILVER_WELLINGTON
).drop("fecha_ejecucion_dt", 
       "rango_ultima_vez_leido_qty", 
       "perimetro_de_instalacion_val", 
       "status_cd")

# COMMAND ----------
df_equipofrio_base = df_equipofrio.select(
    F.col("anho_de_fabricacion").cast("integer"),
    F.col("cliente_id").cast("integer"),
    F.col("cliente_original_id").cast("integer"),
    F.col("canal_cd").cast("string"),
    F.col("subcanal_cd").cast("string"),
    F.col("etiqueta_cd").cast("string"),
    F.col("plan_visitas_frecuencia_cd").cast("string"),
    F.col("ruta_id").cast("integer"),
    F.col("ruta_supervisor_id").cast("string"),
    F.col("ruta_supervisor_txt").cast("string"),
    F.col("clasificacion_abc_cd").cast("string"),
    F.col("oficina_de_ventas_id").cast("string"),
    F.col("oficina_de_ventas_txt").cast("string"),
    F.col("region_comercial_id").cast("string"),
    F.col("region_comercial_txt").cast("string"),
    F.col("material_id").cast("string"),
    F.col("serie_id").cast("string").alias("serie_id"),
    F.col("activo_fijo_id").cast("string"),
    F.col("equipo_id").cast("string"),
    F.col("equipo_typ").cast("string"),
)  # se toman los campos que interesan para el reporte de wellington cruzado

# Elimino columnas innecesarias y casteo los datos ademas de filtrar unicamente equipos de pepsi
df_equipofrio_base = df_equipofrio_base.where(F.col("equipo_cat") == "PEPSI")

# seteo el largo del contenido de la columna de serie del equipo para que coincida con el del archivo wellington
df_equipofrio_base = df_equipofrio_base.withColumn("serie_id", F.lpad("serie_id", 18, "0"))

# Elimino cualquier letra o carácter no numérico en el activo fijo, para unirlo con la tabla wellington
df_equipofrio_base = df_equipofrio_base.withColumn("activo_fijo_id", F.regexp_replace("activo_fijo_id", "[^0-9]", ""))

# Realizo un Lpad para que tengan la misma longitud que el archivo proveniente del proveedor para realizar join de status
df_equipofrio_base = df_equipofrio_base.withColumn("activo_fijo_id", F.lpad("activo_fijo_id", 20, "0"))

# COMMAND ----------
# Elimino cualquier letra o carácter no numérico en el activo fijo, para unirlo con la tabla wellington
df_wellington = (
    df_wellington
    .withColumn("activo_fijo_id", 
                F.regexp_replace("activo_fijo_id", "[^0-9]", "")
    )
)

# Realizo un Lpad para que tengan la misma longitud que el archivo proveniente del proveedor para realizar join de status
df_wellington = (
    df_wellington
    .withColumn("activo_fijo_id",
                F.lpad("activo_fijo_id", 20, "0")
    )
).withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion_dt))

# COMMAND ----------
# Realizo un Inner Join para tener la base final de equipos que tienen controlador wellington,
# y que aparecen en el reporte de la aplicacion.
df_wellington_complete = (
    df_equipofrio_base.join(
        df_wellington, 
        on=("activo_fijo_id"), 
        how="inner"
    )
)

# vamos a guardar el full wellington{country}
path_core_calculo_semaforo = resolve_full_table_path(silver_wellington_table)
print(f"Writing {silver_wellington_table} in {path_core_calculo_semaforo}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("fecha_ejecucion_dt")
)

write_to_datalake(
    df_wellington_complete,
    writer_placeholder,
    full_table_name=silver_wellington_table,
    full_table_path=path_core_calculo_semaforo,    
)
