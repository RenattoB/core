# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F

from pyspark.sql.functions import col, max as spark_max
from datetime import datetime as dt
from dateutil.relativedelta import relativedelta
from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import normalize_string, parse_columns as ps_parse_columns

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_multi_region_obj_name, resolve_full_table_path
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# tablas de entrada,
SILVER_INDICADORES_RN = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn)
SILVER_VENTA_CAJAS_RN = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_venta_cajas_rn)
# tablas de entrada, cierre de mes
SILVER_INDICADORES_RN_CIERRE = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn_cierre)
SILVER_VENTA_CAJAS_RN_CIERRE = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_venta_cajas_rn_cierre)

fecha_flag = dt.strptime(get_current_date_str(), "%Y-%m-%d")
cierre_mes_flag = fecha_flag.day <= 5

# esto es solo para la tabla cierre 
if cierre_mes_flag:
    # Ajustar la fecha de ejecución al último día del mes anterior
    fecha_cierre_dt = (
        fecha_flag.replace(day=1) - relativedelta(days=1)
    ).strftime(conf.analysis_day_format)


    cierre_mes_dt = (
        dt.strptime(fecha_cierre_dt, "%Y-%m-%d")
        .replace(day=1)
        .strftime(conf.analysis_day_format)
    )

    logger.info("fecha de cierre de mes: %s", cierre_mes_dt)

CIERRE_MES = resolve_multi_region_obj_name(
    f"silver_prd.equipo_frio.semaforo_equipo_frio_cierre"
)
# tabla de salida
silver_calculo_semaforo = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_calculo_semafo)
# este solo para los primeros 5 dias
silver_calculo_semaforo_cierre = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_calculo_semafo_cierre)

# Fecha de ejecución base (formato YYYY-MM-DD como string)
fecha_actual_str = get_current_date_str()
workflow_filter_dt = fecha_actual_str

print(f"Execution will contemplate cierre_mes as: {conf.cierre_mes}")

# COMMAND ----------
fecha_ejecucion_dt = dt.strptime(fecha_actual_str, "%Y-%m-%d")

# COMMAND ----------
# Calcular el primer día del mes anterior
previous_month_diary = (fecha_ejecucion_dt.replace(day=1) - relativedelta(months=1)).strftime("%Y-%m-01")
# Calcular el primer día de 2 mes anterior (solo cuando es cierre)
previous_month_close = (fecha_ejecucion_dt.replace(day=1) - relativedelta(months=2)).strftime("%Y-%m-01")

print(previous_month_diary)
print(previous_month_close)
# COMMAND ----------
metas_semaforo_columns = [
    "meta_verde_val",
    "meta_amarillo_max_val",
    "meta_amarillo_min_val",
    "meta_rojo_max_val",
    "meta_rojo_min_val",
    "meta_negro_val",
]  # se seleccionan las columnas relacionadas a las metas de productividad

client_columns = ["cliente_original_id", "ruta_id", "plan_visitas_frecuencia_cd"]

def generar_df_semaforo(indicadores_tbl, cajas_tbl, read_date):

    # utilizo, lectura del historico, esto deberia de cambiar o alguna forma crear el nuestro. 
    df_cierre_mes = spark.table(CIERRE_MES)

    semaforo_historico_max_execution_dt = (
        df_cierre_mes
        .filter(F.col("cierre_mes_dt") == read_date)
        .agg(spark_max("fecha_ejecucion_dt").alias("max_fecha"))
        .collect()[0]["max_fecha"]
    )

    # ---------------------------------------------
    # Obtener los registros del semáforo en esa fecha exacta
    # ---------------------------------------------
    semaforo_historico_df = (
        df_cierre_mes
        .filter(
            (col("cierre_mes_dt") == read_date) &
            (col("fecha_ejecucion_dt") == semaforo_historico_max_execution_dt)
        )
        .select(
            "cliente_id",
            "equipo_cat",
            "semaforo_0_cd",
            "semaforo_1_cd",
            "semaforo_2_cd",
            "semaforo_3_cd"
        )
    )

    # Normalización y limpieza de cliente_id en semáforo histórico
    semaforo_range = range(0, 3)

    semaforo_historico_df = (
        ps_parse_columns(semaforo_historico_df)
        .withColumn("cliente_id", F.lpad(F.col("cliente_id"), 10, "0"))
        .dropDuplicates(["cliente_id", "equipo_cat"])
        .select(
            "cliente_id",
            "equipo_cat",
            *[
                F.when(
                    F.col(f"semaforo_{i}_cd").isin(None, "N/D", "N/A"), None
                ).otherwise(F.col(f"semaforo_{i}_cd")).alias(f"semaforo_{i+1}_cd")
                for i in semaforo_range
            ]
        )
    )

    # tabla de indicadores
    indicadores_df = spark.table(
        indicadores_tbl
        ).where(F.col("fecha_ejecucion_dt") == fecha_actual_str)
    
    # tabla de cajas fisicas
    ventas_df = spark.table(
        cajas_tbl
        ).where(F.col("fecha_ejecucion_dt") == fecha_actual_str)
    
    #agrupa por tipo de equipo y cliente la base de equipos frios para tener un df unico de combinaciones, 
    # se calculan la cantidad de equipos que tiene mediante un conteo de material_id y se suman la cantidad de metas correspondientes a cada equipo
    clientes_metas_df = (
        indicadores_df
        .groupby("cliente_id", "equipo_cat")
        .agg(
            F.countDistinct("serie_id").alias("cantidad_equipos"),
            *[F.sum(normalize_string(c)).alias(normalize_string(c)) for c in metas_semaforo_columns],
        )
    )

    # Construcción del dataset final
    return (
        clientes_metas_df
        .filter(F.col("equipo_cat").isin("PEPSI", "CERVEZA"))
        .join(ventas_df, on=["cliente_id", "equipo_cat"], how="left")
        .join(semaforo_historico_df, on=["cliente_id", "equipo_cat"], how="left")
        .withColumn(
            "client_sales_avg_soft_val",
            F.round(
                F.when(F.col("semaforo_1_cd").isNull() & F.col("semaforo_2_cd").isNull(), F.coalesce(F.col("cajas_mes_offset_minus_0_val"), F.lit(0)))
                 .when(F.col("semaforo_2_cd").isNull(), (F.coalesce(F.col("cajas_mes_offset_minus_0_val"), F.lit(0)) + F.coalesce(F.col("cajas_mes_offset_minus_1_val"), F.lit(0))) / 2)
                 .otherwise((F.coalesce(F.col("cajas_mes_offset_minus_0_val"), F.lit(0)) + F.coalesce(F.col("cajas_mes_offset_minus_1_val"), F.lit(0)) + F.coalesce(F.col("cajas_mes_offset_minus_2_val"), F.lit(0))) / 3)
            )
        )
        .withColumn(
            "client_sales_avg_hard_val",
            (F.coalesce(F.col("cajas_mes_offset_minus_0_val"), F.lit(0)) + F.coalesce(F.col("cajas_mes_offset_minus_1_val"), F.lit(0)) + F.coalesce(F.col("cajas_mes_offset_minus_2_val"), F.lit(0))) / 3
        )
        .withColumn(
            "semaforo_0_cd",
            F.when(F.col("client_sales_avg_soft_val") >= F.col("meta_verde_val"), "VERDE")
             .when(F.col("client_sales_avg_soft_val") >= F.col("meta_amarillo_min_val"), "AMARILLO")
             .when(F.col("client_sales_avg_soft_val") > 0, "ROJO")
             .otherwise("NEGRO")
        )
        .join(indicadores_df.select("cliente_id", "cliente_original_id").dropDuplicates(), on="cliente_id", how="left")
        .join(indicadores_df.select(client_columns).dropDuplicates(["cliente_original_id"]), on="cliente_original_id", how="left")
        .withColumn(
            "necesidad_val",
            F.when(F.col("client_sales_avg_soft_val") >= F.col("meta_verde_val"), F.lit(0))
             .when(F.col("semaforo_1_cd").isNull() & F.col("semaforo_2_cd").isNull(), F.col("meta_verde_val") - F.col("client_sales_avg_soft_val"))
             .when(F.col("semaforo_1_cd").isNull() | F.col("semaforo_2_cd").isNull(), (F.col("meta_verde_val") - F.col("client_sales_avg_soft_val")) * 2)
             .otherwise((F.col("meta_verde_val") - F.col("client_sales_avg_hard_val")) * 3)
        )
        .withColumn(
            "necesidad_amarillo_val",
            F.when(F.col("client_sales_avg_soft_val") >= F.col("meta_amarillo_min_val"), F.lit(0))
             .when(F.col("semaforo_1_cd").isNull() & F.col("semaforo_2_cd").isNull(), F.col("meta_amarillo_min_val") - F.col("client_sales_avg_soft_val"))
             .when(F.col("semaforo_1_cd").isNull() | F.col("semaforo_2_cd").isNull(), (F.col("meta_amarillo_min_val") - F.col("client_sales_avg_soft_val")) * 2)
             .otherwise((F.col("meta_amarillo_min_val") - F.col("client_sales_avg_hard_val")) * 3)
        )
        .withColumn("fecha_ejecucion_dt", F.lit(fecha_actual_str))
    )
# COMMAND ----------
# Ejecutar con tablas cierre de mes
if cierre_mes_flag:

    rojo_mas_negro_cierre_df = generar_df_semaforo(SILVER_INDICADORES_RN_CIERRE, SILVER_VENTA_CAJAS_RN_CIERRE, previous_month_close)

    rojo_mas_negro_cierre_df = rojo_mas_negro_cierre_df.withColumn("cierre_mes_dt", F.lit(cierre_mes_dt))

    # vamos a guardar la informacion en el semaforo_{country}
    path_core_calculo_semaforo_cierre = resolve_full_table_path(silver_calculo_semaforo_cierre)
    print(f"Writing {silver_calculo_semaforo_cierre} in {path_core_calculo_semaforo_cierre}")

    # configuramos el guardado
    writer_placeholder = (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("fecha_ejecucion_dt")
    )

    write_to_datalake(
        rojo_mas_negro_cierre_df,
        writer_placeholder,
        full_table_name=silver_calculo_semaforo_cierre,
        full_table_path=path_core_calculo_semaforo_cierre,    
    )

# COMMAND ----------
# Ejecutar con tablas diarias
rojo_mas_negro_df = generar_df_semaforo(SILVER_INDICADORES_RN, SILVER_VENTA_CAJAS_RN, previous_month_diary)

# vamos a guardar la informacion en el semaforo_{country}
path_core_calculo_semaforo = resolve_full_table_path(silver_calculo_semaforo)
print(f"Writing {silver_calculo_semaforo} in {path_core_calculo_semaforo}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("fecha_ejecucion_dt")
)

write_to_datalake(
    rojo_mas_negro_df,
    writer_placeholder,
    full_table_name=silver_calculo_semaforo,
    full_table_path=path_core_calculo_semaforo,    
)
