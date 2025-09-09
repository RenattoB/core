# Databricks notebook source

# COMMAND ----------

from src.project import task_init
from src.utils.time_series import create_rolling_features

import datetime
import pytz
from dateutil.relativedelta import relativedelta

# importar librerias
import pyspark.sql.functions as F
import time
from concurrent.futures import ThreadPoolExecutor
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark,_, conf,_ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
rtm_efectividad_table = f"reports_prd.cbc_regional.rtm_rep_efectividad_con_pedidos"
calendario_table = f"commercial_prd.calendario_public.calendario"
# ESCRITURA
mdi_efectividad_atencion_diario_table = f"commercial_{conf.env}.cliente_private.mdi_efectividad_atencion_diario"
mdi_efectividad_atencion_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_efectividad_atencion_mensual"

# COMMAND ----------

MESES_DEL_PASADO_A_PROCESAR=3
MESES_DEL_PASADO_ROLLING=6

default_max_date = datetime.datetime.now(pytz.timezone("America/Guatemala")) - relativedelta(days=1)

default_min_date = (
    default_max_date - relativedelta(months=MESES_DEL_PASADO_A_PROCESAR)
).replace(day=1)

# Set date parameters directly instead of using widgets
min_date_str = default_min_date.strftime("%Y-%m-%d")
max_date_str = default_max_date.strftime("%Y-%m-%d")

min_date_rolling_str = (datetime.datetime.strptime(min_date_str, "%Y-%m-%d") - relativedelta(months=MESES_DEL_PASADO_ROLLING)).strftime("%Y-%m-%d")

print(f"Procesando historico desde: {min_date_str} a {max_date_str}")
print(f"Rolling desde: {min_date_rolling_str}")

# COMMAND ----------

date_format = 'yyyy-MM-dd'

# COMMAND ----------

# se carga el dataframe de visitas creado por el equipo de CBC Regional y se agregan los campos necesarios para los calculos de las diferentes efectividades agrupado
# a nivel de cliente y mes

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
visitas_base_diario_df = (
    spark.table(rtm_efectividad_table)
    .filter(F.col("fecha_visita_dt").between(min_date_rolling_str, max_date_str))
    .select(
        "cliente_id",
        F.col("fecha_visita_dt").alias("fecha_dt"),
        F.dayofweek("fecha_visita_dt").alias("dia_semana_cd"),
        F.to_date(F.date_trunc("month", F.col("fecha_visita_dt"))).alias("periodo_mes_dt"),
        "distancia_val",
        "programada_flag",
        "compra_programada_flag",
        "total_con_compra_flag",
        "presencial_flag",
        "digital_flag",
        "telsell_flag"
    )
    # segun premisa de cbc regional no se toma en cuenta los dias domingo
    .filter(F.col("dia_semana_cd").isin(2, 3, 4, 5, 6, 7))
    .na.fill(0)
    .groupBy("cliente_id", "fecha_dt", "periodo_mes_dt")
    .agg(
        # se crean los 2 escenarios posibles en los cuales se toma como visita programada, estos con el prefijo 1 y 2 ya que el resultado final sera sumado en un unico campo
        F.sum(F.col("programada_flag")).alias("visitas_programadas_val_1"),
        F.sum(
            F.when(
                (F.col("programada_flag") == 0) & (F.col("total_con_compra_flag") == 0),
                F.col("digital_flag"),
            ).otherwise(0)
        ).alias("visitas_programadas_val_2"),
        # se agregan los 3 escenarios de visitas efectivas
        F.sum(
            F.when(
                (F.col("distancia_val") > 0) & (F.col("distancia_val") <= 200),
                F.col("programada_flag"),
            ).otherwise(0)
        ).alias("visitas_programadas_efectivas_val"),
        F.sum(
            F.when(
                (F.col("distancia_val") > 0) & (F.col("distancia_val") <= 200),
                1,
            ).otherwise(0)
        ).alias("visitas_efectivas_val"),
        F.sum(
            F.when(
                (F.col("programada_flag") == 0)
                & (F.col("distancia_val") > 0)
                & (F.col("distancia_val") <= 200),
                1,
            ).otherwise(0)
        ).alias("visitas_no_programadas_efectivas_val"),
        # se crean los 3 escenarios posibles en los cuales se toma como visita programada con compra, estos con el prefijo 1, 2 y 3 ya que el resultado final sera sumado en un unico campo
        F.sum(F.col("compra_programada_flag")).alias("visitas_programadas_con_compra_val_1"),
        F.sum(
            F.when(
                (F.col("programada_flag") == 1) & (F.col("compra_programada_flag") == 0),
                F.col("digital_flag"),
            ).otherwise(0)
        ).alias("visitas_programadas_con_compra_val_2"),
        F.sum(
            F.when(
                (F.col("programada_flag") == 0) & (F.col("compra_programada_flag") == 0),
                F.col("digital_flag"),
            ).otherwise(0)
        ).alias("visitas_programadas_con_compra_val_3"),
        # se crean los 2 escenarios posibles en los cuales se toma como visita con compra, estos con el prefijo 1 y 2 ya que el resultado final sera sumado en un unico campo
        F.sum(
            F.col("total_con_compra_flag"),
        ).alias("visitas_con_compra_val_1"),
        F.sum(
            F.when(
                (F.col("total_con_compra_flag") == 0),
                F.col("digital_flag"),
            ).otherwise(0)
        ).alias("visitas_con_compra_val_2"),
         # calcular cantidad de clientes visitados sin compra
        F.sum(
            F.when(
                (F.col("distancia_val") > 0)
                & (F.col("distancia_val") <= 200)
                & (F.col("compra_programada_flag") == 0)
                & (F.col("digital_flag") == 0),
                F.col("programada_flag"),
            ).otherwise(0)
        ).alias("visitas_programadas_sin_compra_val"),
    )
    # se suman los campos donde se generaban diferentes escenarios, adicional se agregan otros campos que resultan de la resta entre valores
    .select(
        F.col("cliente_id"),
        F.col("fecha_dt"),
        F.col("periodo_mes_dt"),
        (F.col("visitas_programadas_val_1") + F.col("visitas_programadas_val_2")).alias("visitas_programadas_val"),
        F.col("visitas_programadas_efectivas_val"),
        F.col("visitas_efectivas_val"),
        (F.col("visitas_programadas_con_compra_val_1") + F.col("visitas_programadas_con_compra_val_2") + F.col("visitas_programadas_con_compra_val_3")).alias("visitas_programadas_con_compra_val"),
        (F.col("visitas_con_compra_val_1") + F.col("visitas_con_compra_val_2")).alias("visitas_con_compra_val"),
        F.col("visitas_programadas_sin_compra_val")
    )
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

metrics_list = ['visitas_programadas_val', 
                'visitas_programadas_efectivas_val', 
                'visitas_efectivas_val', 
                'visitas_programadas_con_compra_val', 
                'visitas_con_compra_val', 
                'visitas_programadas_sin_compra_val']

# Optimización: Seleccionar solo columnas necesarias y aplicar filtros temprano
calendario_df = (
    spark.table(calendario_table)
    .filter(F.col("fecha_dt").between(min_date_rolling_str, max_date_str))
    .select("fecha_dt", "periodo_mes_dt")
    .distinct()
)

# Optimización: Extraer clientes únicos una sola vez y reutilizar
clientes_unicos = visitas_base_diario_df.select("cliente_id").distinct()

# Optimización: Usar broadcast join para pequeñas tablas
calendario_clientes_df = calendario_df.crossJoin(F.broadcast(clientes_unicos))

# Optimización: Seleccionar solo columnas necesarias antes del join
visitas_base_diario_rolling_df = (
    calendario_clientes_df
    .select("cliente_id", "fecha_dt")
    .distinct()
    .join(visitas_base_diario_df, ["cliente_id", "fecha_dt"], "left")
    .na.fill(0)
)

# Optimización: Cachear estratégicamente
visitas_base_diario_df.cache()

visitas_base_diario_rolling_df = create_rolling_features(
    visitas_base_diario_rolling_df, 
    metrics_list,
    ['sum'], 
    [7,14,30],
    ['cliente_id', 'fecha_dt'],
    'cliente_id', 
    'fecha_dt',
    'd'
)

visitas_base_diario_procesado_df = (
    visitas_base_diario_df
    .join(visitas_base_diario_rolling_df, ["cliente_id", "fecha_dt"], "left")
    .filter(F.col("fecha_dt").between(min_date_str, max_date_str))
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Generar la agregación a nivel de mes directamente desde los datos base
# en lugar de leer desde la tabla diaria después de escribirla
visitas_base_mensual_df = (
    visitas_base_diario_df
    .groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        *[
            F.sum(c).alias(c)
            for c in metrics_list
        ]
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Encadenar transformaciones
visitas_base_mensual_df = (    
    visitas_base_mensual_df
    .withColumn(
        "efectividad_visita_val",
        F.col("visitas_programadas_efectivas_val") / F.col("visitas_programadas_val") * 100,
    )
    .withColumn(
        "efectividad_compra_val",
        F.col("visitas_programadas_con_compra_val") / F.col("visitas_programadas_val") * 100,
    )
    .withColumn(
        "efectividad_atencion_val",
        (F.col("visitas_programadas_con_compra_val") + F.col("visitas_programadas_sin_compra_val")) / F.col("visitas_programadas_val") * 100,
    )
    .cache()
)

# COMMAND ----------

# Optimización: Seleccionar solo columnas necesarias antes del join
calendario_clientes_mensual_df = calendario_clientes_df.select(
    "cliente_id", "periodo_mes_dt"
).distinct()

visitas_base_mensual_rolling_df = (
    calendario_clientes_mensual_df
    .join(visitas_base_mensual_df, ["cliente_id", "periodo_mes_dt"], "left")
    .na.fill(0)
    .repartition(F.col("cliente_id"))
)

rolling_windows = [3, 6]

visitas_base_mensual_rolling_df = create_rolling_features(
    visitas_base_mensual_rolling_df, 
    metrics_list,
    ['sum'], 
    rolling_windows,
    ['cliente_id', 'periodo_mes_dt'],
    'cliente_id', 
    'periodo_mes_dt',
    'm'
)

# Optimización: Encadenar transformaciones para cálculos de efectividad
for window in rolling_windows:
    visitas_base_mensual_rolling_df = (
        visitas_base_mensual_rolling_df
        .withColumn(
            f"efectividad_visita_u{window}m_val",
            F.col(f"visitas_programadas_efectivas_u{window}m_sum_val") / F.col(f"visitas_programadas_u{window}m_sum_val") * 100
        )
        .withColumn(
            f"efectividad_compra_u{window}m_val",
            F.col(f"visitas_programadas_con_compra_u{window}m_sum_val") / F.col(f"visitas_programadas_u{window}m_sum_val") * 100
        )
        .withColumn(
            f"efectividad_atencion_u{window}m_val",
            (F.col(f"visitas_programadas_con_compra_u{window}m_sum_val") + F.col(f"visitas_programadas_sin_compra_u{window}m_sum_val")) / F.col(f"visitas_programadas_u{window}m_sum_val") * 100
        )
    )

# Optimización: Aplicar filtros temprano y repartición por clave de join
visitas_base_mensual_procesado_df = (
    visitas_base_mensual_df
    .join(visitas_base_mensual_rolling_df.repartition(F.col("cliente_id")), ['cliente_id', 'periodo_mes_dt'], 'right')
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# FUNCIONES DE ESCRITURA: diario y mensual

def write_diario():
    table_full_name = mdi_efectividad_atencion_diario_table
    write_to_datalake(
        visitas_base_diario_procesado_df,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .format("delta")
            #.partitionBy("fecha_dt")
            .option("mergeSchema", "true")
            .option("replaceWhere", f"fecha_dt >= '{min_date_str}' AND fecha_dt <= '{max_date_str}'")
            .option("overwriteSchema", "true")
            # Optimización: Configurar propiedades de Delta para mejor rendimiento
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
        ),
        full_table_name=table_full_name,
        full_table_path=resolve_full_table_path(table_full_name),
    )

def write_mensual():
    table_full_name = mdi_efectividad_atencion_mensual_table
    write_to_datalake(
        visitas_base_mensual_procesado_df,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .format("delta")
            #.partitionBy("periodo_mes_dt") No usa particiones desde su creacion
            .option("mergeSchema", "true")
            .option("replaceWhere", f"periodo_mes_dt >= '{min_date_str}' AND periodo_mes_dt <= '{max_date_str}'")
            .option("overwriteSchema", "true")
            # Optimización: Configurar propiedades de Delta para mejor rendimiento
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
        ),
        full_table_name=table_full_name,
        full_table_path=resolve_full_table_path(table_full_name),
    )

# COMMAND ----------

# FUNCIONES DE OPTIMIZE + ZORDER

def optimize_diario():
    spark.sql(f"OPTIMIZE {mdi_efectividad_atencion_diario_table} ZORDER BY (cliente_id)")

def optimize_mensual():
    spark.sql(f"OPTIMIZE {mdi_efectividad_atencion_mensual_table} ZORDER BY (cliente_id)")

# COMMAND ----------

# EJECUTAR ESCRITURAS EN PARALELO

with ThreadPoolExecutor(max_workers=2) as executor:
    future1 = executor.submit(write_diario)
    time.sleep(3)  # Pequeño delay para evitar colisiones de delta_log/metastore
    future2 = executor.submit(write_mensual)
    future1.result()
    future2.result()

# COMMAND ----------

# EJECUTAR OPTIMIZACIONES EN PARALELO

with ThreadPoolExecutor(max_workers=2) as executor:
    opt1 = executor.submit(optimize_diario)
    opt2 = executor.submit(optimize_mensual)
    opt1.result()
    opt2.result()

# COMMAND ----------

# Limpieza de caché para liberar recursos de memoria
visitas_base_diario_df.unpersist()
visitas_base_mensual_df.unpersist()
