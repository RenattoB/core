# Databricks notebook source
# COMMAND ----------
import pyspark.sql.functions as F
import pyspark.sql.types as T

from datetime import datetime, timedelta
from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import generic_cold_machine_union

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

#variables generales
BRONZE_CATALOG = conf.bronze_catalog
fecha_ejecucion_dt = get_current_date_str()
config_cold_machine = conf.country_cold_machine  # tipo: ojo esta variale esta en el conf, donde coloco varias configuraciones.

# tablas de entrada
equi_table = f"{BRONZE_CATALOG}.sap_integration.eqkt"
# tablas de entrada, vienen del maestro de equipo frio
indicadores_equi = conf.silver.tables.equipo_frio_indicadores_rn
wellington_daily = conf.silver.tables.equipo_frio_wellington
semaforo_equi = conf.silver.tables.equipo_frio_calculo_semafo

# Tabla de salida en commercial
commercial_full_table_name = conf.commercial.tables.equipo_frio_resultado

# fecha lectua
fecha_dt = (datetime.strptime(fecha_ejecucion_dt, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")

# Te puedes borrar todos estos print si quieres son por gusto elige printear como quieras lo que quieras
logger.info("Fecha de ejecución: %s", fecha_ejecucion_dt)
logger.info("Fecha de lectura tablas: %s", fecha_dt)
logger.info("Tabla de destino: %s", commercial_full_table_name)

# COMMAND ----------
# leo tabla bronze
equipo_frio_name = spark.table(equi_table).select(
    F.col("EQUNR").alias("equipo_id"),
    F.col("EQKTX").alias("name")
)

# Defino columnas que necesito
select_list_indicadores = ["cliente_original_id", "cliente_id", "pais_cd", "equipo_cat", "equipo_id", "serie_id", "material_id"]
select_list_wellington = ["pais_cd" ,"serie_id", "status_leido_este_mes_bool", "status_leido_ultimos_30_dias_bool"]

# genero el union en base a la lista de configuracion de equipo frio, ya que no todos los paises tiene equipo frio
# es ese union algo feo que se hacia ante ahora es mas controlado y si se activa algun pais lo tomara en cuenta :)
# siempre y cuando tenga un flujo de equipo frio
df_indicadores_equi = generic_cold_machine_union(spark, indicadores_equi, config_cold_machine, fecha_dt, select_list_indicadores)
df_semaforo_equi = generic_cold_machine_union(spark, semaforo_equi, config_cold_machine, fecha_dt, None)
df_wellington_daily = generic_cold_machine_union(spark, wellington_daily, config_cold_machine, fecha_dt, select_list_wellington)

# COMMAND ----------
# hago transformaciones necesarias para los df
df_indicadores_equi = (
    df_indicadores_equi
    .withColumn(
        "serie_id",
        F.lpad(F.col("serie_id"), 20, "0")
    )
)

df_wellington_daily = (
    df_wellington_daily
    .withColumn(
        "serie_id",
        F.lpad(F.col("serie_id"), 20, "0")
    )
)

# COMMAND ----------
#unifico equipo frio base con wellington y agrega nombre a equipos frios
equipo_frio_base_general_df = (
    df_indicadores_equi
    .join(
        df_wellington_daily,
        on=["pais_cd", "serie_id"],
        how="left"
    )
    .join(
        equipo_frio_name,
        on=["equipo_id"],
        how="left"
    )
)

# filtramos para solo tener clientes validos y renombramos
equipo_frio_base_general_df = (
    equipo_frio_base_general_df
    .select(
        F.col("cliente_original_id"),
        F.col("pais_cd"),
        F.col("equipo_cat"),
        F.col("equipo_id").alias("cooler_id"),
        F.col("serie_id").alias("serie"),
        F.col("material_id").alias("model"),
        F.col("name"),
        F.col("status_leido_este_mes_bool"),
        F.col("status_leido_ultimos_30_dias_bool"),
    )
    .where(
        (F.col("cliente_original_id").isNotNull()) & (F.length(F.col("cliente_id")) > 0)
    )
)

# COMMAND ----------
# armamos una lista de los coolers que tiene cada uno de los clientes
equipos_por_cliente_df = (
    equipo_frio_base_general_df
    .groupBy("cliente_original_id", "pais_cd", "equipo_cat")
    .agg(        
        F.collect_list(
            F.struct(
                F.col("cooler_id"),
                F.col("serie"),
                F.col("model"),
                F.col("name"),
                F.col("status_leido_este_mes_bool"),
                F.col("status_leido_ultimos_30_dias_bool"),
            )
        ).alias("coolers_list")
    )
)

# COMMAND ----------

total_goal_template = """
    CASE
        WHEN totalGoalSoftAvg>=meta_{goal_cd}_val then 0
        WHEN semaforo_1_cd is null and semaforo_2_cd is null THEN meta_{goal_cd}_val - totalGoalSoftAvg
        WHEN semaforo_1_cd is null or semaforo_2_cd is null THEN (meta_{goal_cd}_val - totalGoalSoftAvg)*2
        ELSE (meta_{goal_cd}_val - totalGoalHardAvg)*3
    END
    """

equipo_frio_api_df = (
    df_semaforo_equi
    .select(
        "*",
        F.expr("(0 + COALESCE(cajas_mes_offset_minus_1_val, 0) + COALESCE(cajas_mes_offset_minus_2_val, 0)) / 3").alias("totalGoalHardAvg"),
        F.expr("""
        ROUND(
            CASE
                WHEN semaforo_1_cd is null and semaforo_2_cd is null THEN 0
                WHEN semaforo_2_cd is null THEN (0+COALESCE(cajas_mes_offset_minus_1_val,0))/2
                ELSE (0 +COALESCE(cajas_mes_offset_minus_1_val,0) + COALESCE(cajas_mes_offset_minus_2_val,0))/3
            END
        )
        """).alias("totalGoalSoftAvg"),
    )
    .select(
        "*",
        F.expr(total_goal_template.format(goal_cd="verde")).alias("totalGoal"),
        F.expr(total_goal_template.format(goal_cd="amarillo_min")).alias("totalMinimumGoal"),
    )    
    .join(
        equipos_por_cliente_df, 
        on=["cliente_original_id", "equipo_cat"], 
        how="left")
)  # se toma el status de rojo mae negro de la fecha de ejecucion y se cruza con el df del paso anterior

df_Resultado = (
    equipo_frio_api_df
    .select(
        F.col("cliente_original_id").cast(T.StringType()).alias("idCustomer"),
        F.col("pais_cd").cast(T.StringType()).alias("country"),
        #      F.lit(conf.country_cd).alias("countryCode"), # awaiting MC1 adaptation
        F.col("equipo_cat").cast(T.StringType()).alias("machineType"),
        F.col("coolers_list").alias("listColdMachine"),
        F.col("ruta_id").cast(T.IntegerType()).alias("route"),
        F.col("ruta_id").cast(T.StringType()).alias("_route"),
        F.col("plan_visitas_frecuencia_cd").cast(T.StringType()).alias("frecuency"),
        F.col("meta_verde_val").cast(T.DoubleType()).alias("machineMonthlyGoal"),
        F.col("client_sales_avg_soft_val").cast(T.DoubleType()).alias("objetive"),
        F.col("necesidad_val").cast(T.DoubleType()).alias("machineNecessity"),
        F.col("cajas_mes_offset_minus_0_val").cast(T.DoubleType()).alias("machineSoldBoxesMonthOne"),
        F.col("semaforo_0_cd").cast(T.StringType()).alias("trafficLightsMonthOne"),
        F.col("semaforo_1_cd").cast(T.StringType()).alias("trafficLightsMonthTwo"),
        F.col("semaforo_2_cd").cast(T.StringType()).alias("trafficLightsMonthThree"),            
        F.col("totalGoal").cast(T.DoubleType()).alias("totalGoal"),
        F.col("totalMinimumGoal").cast(T.DoubleType()).alias("totalMinimumGoal"),
    )
    .filter(
        F.col("plan_visitas_frecuencia_cd").isNotNull()
    )
    .withColumn(
        "status", 
        F.lit("PENDING")
    )
    .withColumn(
        "createdDate",
        F.date_format(F.current_date(), "yyyy-MM-dd'T'HH:mm:ss.SSS'+0000'").cast("timestamp")
    )
) 

# COMMAND ----------
# listo primera task todo bonito a guardar
path_cold_machine = resolve_full_table_path(commercial_full_table_name)

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("overwriteSchema", "true")
)

# vamos a guardar la data, de los excels
write_to_datalake(
    df=df_Resultado,
    writer_placeholder=writer_placeholder,
    full_table_name=commercial_full_table_name,
    full_table_path=path_cold_machine,             
)

logger.info(f"✅ Escritura completada para: {commercial_full_table_name}")
spark.sql(f"OPTIMIZE {commercial_full_table_name}")