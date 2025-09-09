# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F

from pyspark.sql import Window
from delta.tables import DeltaTable
from src.project import task_init
from src.utils.logging_config import get_logger

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_full_table_path
from pyspark.sql.utils import AnalysisException
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

fecha_ejecucion = get_current_date_str()

# Resolución de nombres de tablas
COLD_MACHINE_BASE = conf.silver.tables.equipo_frio_base # es esta ${silver_catalog}.equipo_frio.equipo_frio_base, es una vista que se genera anteriormente
MOV_COLD_MACHINE_H = conf.silver.tables.mov_equipo_frio # es esta commercial_${dls.env}.equipo_frio_public.historico_movimiento_coolers
#tabla salida
movimientos_equipo_frio =  conf.silver.tables.equipo_frio_movimientos # Nueva Tabla silver_dev.equipo_frio.movimientos_equipo_frio

# COMMAND ----------
fecha_ejecucion = get_current_date_str()
# Columnas que se usarán en la comparación y exportación
columnas_hist = [    
    "equipo_id",            
    "serie_id",
    "material_id",
    "cliente_id",
    "fecha_inicio_asignacion_dt",
    "fecha_fin_asignacion_dt",
    "responsable_cooler_id",
    "ultima_asignacion_flag"
]

# Intenta leer la tabla actual si es que existe, sino, fuerza el full_run
try:
    # Intenta leer la tabla por si no existe
    df_movimientos_equipo_frio = DeltaTable.forName(
        spark, movimientos_equipo_frio
    )
    # Usamos el conector delta directamente, para poder hacer merge después
    create_table = False
except AnalysisException:
    print(
        f"La tabla {movimientos_equipo_frio} no existe. Se forzará un crear la tabla"
    )
    # Con esto garantizamos que se cree más adelante
    create_table = True

# COMMAND ----------
# Si la tabla no existe, creamos a partir del histórico
if create_table:
    # Leemos el histórico y filtramos columnas necesarias
    df_hist = (
        spark.read.table(MOV_COLD_MACHINE_H)
        .select(columnas_hist)
        .withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion))
    )

    path_core_cold_machine = resolve_full_table_path(movimientos_equipo_frio)
    print(f"Writing {movimientos_equipo_frio} in {path_core_cold_machine}")

    write_to_datalake(
        df_hist,
        (DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")),
        full_table_name=movimientos_equipo_frio,
        full_table_path=path_core_cold_machine,        
    )
    
    print(f"Tabla {movimientos_equipo_frio} creada correctamente.")

# COMMAND ----------
# 1. Cargar foto del dia, diario generado por cold_machine_base
df_diario = (
    spark.table(COLD_MACHINE_BASE)    
).where(F.col("fecha_ejecucion_dt") == fecha_ejecucion)

# 2. Cargar histórico nuevo con fecha de ejecución actual añadida
df_historico = (
    spark.table(movimientos_equipo_frio)
).where(F.col("ultima_asignacion_flag") == "1")

# COMMAND ----------
# 3. Última asignación por equipo
ventana_equipo = Window.partitionBy("equipo_id", "serie_id").orderBy(F.desc("fecha_ejecucion_dt"))
df_hist_ultimo = (
    df_historico
    .withColumn("orden", F.row_number().over(ventana_equipo))
    .filter(F.col("orden") == 1)
    .drop("orden")
)

# 4. Comparación
df_comparado = df_diario.alias("diario").join(
    df_hist_ultimo.alias("hist"),
    on=["equipo_id", "serie_id"],
    how="left"
)
# COMMAND ----------
# 5. Detección de cambios
df_cambios = df_comparado.filter(
    F.col("hist.responsable_cooler_id").isNull() |
    (F.col("diario.responsable_cooler_id") != F.col("hist.responsable_cooler_id"))
)


# COMMAND ----------
# 6. Columnas necesarias para los nuevos movimientos
df_cambios = df_cambios.select(
    F.col("diario.equipo_id").alias("equipo_id"),
    F.col("diario.serie_id").alias("serie_id"),
    F.col("diario.material_id").alias("material_id"),
    F.col("diario.cliente_id").alias("cliente_id"),
    F.col("diario.responsable_cooler_id").alias("responsable_cooler_id"),
    F.col("diario.tipo_responsable_cd").alias("tipo_responsable_cd")
)

if create_table:
    # 7. Nuevos registros primera ejecucion
    df_nuevos_movimientos = (
        df_cambios
        .withColumn("fecha_inicio_asignacion_dt", F.lit("2025-01-01").cast("date"))
        .withColumn("fecha_fin_asignacion_dt", F.lit("2099-12-31").cast("date"))
        .withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion).cast("date"))
        .withColumn("ultima_asignacion_flag", F.lit(1))
    )
else:
    # 7. Nuevos registros lo normal 
    df_nuevos_movimientos = (
        df_cambios
        .withColumn("fecha_inicio_asignacion_dt", F.lit(fecha_ejecucion).cast("date"))
        .withColumn("fecha_fin_asignacion_dt", F.lit("2099-12-31").cast("date"))
        .withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion).cast("date"))
        .withColumn("ultima_asignacion_flag", F.lit(1))
    )


# 8. Cerrar anteriores (fin = fecha ejec - 1, flag = 0)
equipos_actualizados = df_nuevos_movimientos.select("equipo_id", "serie_id").distinct()
df_actualizaciones = (
    df_historico.alias("h")
    .join(equipos_actualizados.alias("e"), on=["equipo_id", "serie_id"], how="inner")
    .filter("h.fecha_fin_asignacion_dt = '2099-12-31'")
    .withColumn("fecha_fin_asignacion_dt", F.expr(f"date_sub(date('{fecha_ejecucion}'), 1)"))
    .withColumn("ultima_asignacion_flag", F.lit(0))
    .withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion))
)

# COMMAND ----------
# guardo la data de los movimentos, al fin salio gracias equipo :D
# ojito al inicio del historial habran muchos cambios los cuales en la mayor parte son los,
# equipos frios que fueron descartados y tendran la fecha del dia incio de historial, 
# ya que el historial anterior no contemplaban todos los movimientos. 

# 9. Ejecutar merges
tabla_destino = DeltaTable.forName(spark, movimientos_equipo_frio)

# 9.1 Actualizar registros anteriores
tabla_destino.alias("hist").merge(
    source=df_actualizaciones.alias("upd"),
    condition="""
        hist.equipo_id = upd.equipo_id AND
        hist.serie_id = upd.serie_id AND
        hist.fecha_fin_asignacion_dt = date('2099-12-31')
    """
).whenMatchedUpdateAll().execute()

# 9.2 Insertar nuevos movimientos
tabla_destino.alias("hist").merge(
    source=df_nuevos_movimientos.alias("nuevos"),
    condition="""
        hist.equipo_id = nuevos.equipo_id AND
        hist.serie_id = nuevos.serie_id AND
        hist.cliente_id <=> nuevos.cliente_id AND
        hist.fecha_inicio_asignacion_dt = nuevos.fecha_inicio_asignacion_dt AND
        hist.fecha_ejecucion_dt = nuevos.fecha_ejecucion_dt
    """
).whenNotMatchedInsertAll().execute()