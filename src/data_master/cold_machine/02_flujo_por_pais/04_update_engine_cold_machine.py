# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T

from src.project import task_init
from src.utils.logging_config import get_logger

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_multi_region_obj_name, resolve_full_table_path
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# COMMAND ----------
# tablas de entrada
SILVER_INDICADORES_RN = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn)
SILVER_SEMAFORO = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_calculo_semafo)
SILVER_WELLINGTON = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_wellington)

# tablas de salida
silver_final_table = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_actualizacion)

# COMMAND ----------
fecha_ejecucion = get_current_date_str()
# empezamos con la consolidacion
equipo_frio_base_general_df = spark.table(
    SILVER_INDICADORES_RN
).select(
        F.col("cliente_original_id"),
        F.col("cliente_id"),
        F.col("pais_cd"),
        F.col("equipo_cat"),
        F.col("equipo_id"),
        F.col("serie_id"),
        F.col("material_id")
    ).where(F.col("fecha_ejecucion_dt") == fecha_ejecucion)

wellington_df = spark.table(
    SILVER_WELLINGTON
).select(
        F.col("serie_id"),
        F.col("status_leido_este_mes_bool"),
        F.col("status_leido_ultimos_30_dias_bool"),
    ).where(F.col("fecha_ejecucion_dt") == fecha_ejecucion)

semaforo_df = spark.table(
    SILVER_SEMAFORO
).where(F.col("fecha_ejecucion_dt") == fecha_ejecucion)

# COMMAND ----------
equipo_frio_base_general_df = (
    equipo_frio_base_general_df.join(
        wellington_df,
        on="serie_id",
        how="left"
    )
).select(
        F.col("cliente_original_id"),
        F.col("pais_cd"),
        F.col("equipo_cat"),
        F.col("equipo_id").alias("cooler_id"),
        F.lpad(F.col("serie_id") ,20,"0").alias("serie"),
        F.col("material_id").alias("model"),
        F.col("status_leido_este_mes_bool"),
        F.col("status_leido_ultimos_30_dias_bool"),
    )

equipos_por_cliente_df = (
    equipo_frio_base_general_df
    .filter("cliente_original_id is not null and LENGTH(cliente_id)>0")
    .groupby("cliente_original_id", "pais_cd", "equipo_cat")
    .agg(
        F.collect_list(
            F.struct(
                "cooler_id",
                "serie",
                "model",
                "status_leido_este_mes_bool",
                "status_leido_ultimos_30_dias_bool",
            )
        ).alias("coolers_list")
    )
)  # se realiza un collect para integrar todos los equipos y sus estatus en una lista dentro del campo cooler list

# COMMAND ----------
equipo_frio_api_df = (
    semaforo_df.join(
        equipos_por_cliente_df,
        on=["cliente_original_id","equipo_cat"],
        how="left"
    ).select(
        F.col("cliente_original_id").cast(T.StringType()).alias("idCustomer"),
        F.col("pais_cd").cast(T.StringType()).alias("country"),
        F.col("equipo_cat").cast(T.StringType()).alias("machineType"),
        F.col("coolers_list").alias("listColdMachine"),
        F.col("ruta_id").cast(T.IntegerType()).alias("route"),
        F.col("ruta_id").cast(T.StringType()).alias("_route"),
        F.col("plan_visitas_frecuencia_cd").cast(T.StringType()).alias("frecuency"),
        F.col("meta_verde_val").cast(T.DoubleType()).alias("machineMonthlyGoal"),
        F.col("client_sales_avg_soft_val").cast(T.DoubleType()).alias("objetive"),
        F.col("necesidad_val").cast(T.DoubleType()).alias("machineNecessity"),
        F.col("semaforo_0_cd").cast(T.StringType()).alias("trafficLightsMonthOne"),
        F.col("semaforo_1_cd").cast(T.StringType()).alias("trafficLightsMonthTwo"),
        F.col("semaforo_2_cd").cast(T.StringType()).alias("trafficLightsMonthThree"),
    )
)

# COMMAND ----------
# vamos a guardar la tabla actualiza motor equipo frio la consolidacion de todo, por {country}
path_core_equipo_frio_latest = resolve_full_table_path(silver_final_table)
print(f"Writing {silver_final_table} in {path_core_equipo_frio_latest}")

write_to_datalake(
    equipo_frio_api_df,
    (DataFrameWriterPlaceholder()
     .mode("overwrite")
     .option("overwriteSchema", "true")
     .option("delta.autoOptimize.optimizeWrite", "true")
     .option("delta.autoOptimize.autoCompact", "true")
     ),
    full_table_name=silver_final_table,
    full_table_path=path_core_equipo_frio_latest,    
)

spark.sql(f"OPTIMIZE {silver_final_table}")