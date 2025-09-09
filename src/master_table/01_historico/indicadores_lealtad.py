# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
balance_puntos_lealtad_table = f"commercial_prd.loyalty_public.balance_puntos_lealtad"
# ESCRITURA
mdi_lealtad_table = f"commercial_{conf.env}.cliente_private.mdi_lealtad"

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, seleccionar solo columnas necesarias
df_lealtad = (
    spark.table(balance_puntos_lealtad_table)
    .select(
        "cliente_id",
        "documento_ventas_id",
        "fecha_transaccion_dt",
        "puntos_ganados_val",
        "puntos_redimidos_val"
    )
    .withColumn("periodo_mes_dt", F.date_trunc("month", F.col("fecha_transaccion_dt")))
    .withColumn("acumulacion_flag", F.when(F.col("puntos_ganados_val") != 0, F.lit(1)).otherwise(F.lit(0)))
    .withColumn("redencion_flag", F.when(F.col("puntos_redimidos_val") != 0, F.lit(1)).otherwise(F.lit(0)))
)

# Optimización: Repartición por clave de agrupación
df_lealtad = (
    df_lealtad.groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        F.sum(F.col("puntos_ganados_val")).alias("puntos_ganados_val"),
        F.sum(F.col("puntos_redimidos_val")).alias("puntos_redimidos_val"),
        F.coalesce(F.sum(F.col("acumulacion_flag")), F.lit(0)).cast("integer").alias("transacciones_de_acumulacion_puntos_lealtad_val"),
        F.coalesce(F.sum(F.col("redencion_flag")), F.lit(0)).cast("integer").alias("transacciones_de_redencion_puntos_lealtad_val")
    )
    .withColumn("transacciones_total_lealtad_val", 
                F.col("transacciones_de_acumulacion_puntos_lealtad_val") + F.col("transacciones_de_redencion_puntos_lealtad_val"))
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_lealtad_table

write_to_datalake(
    df_lealtad,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),

    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),

)
