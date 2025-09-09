# Databricks notebook source

# COMMAND ----------

# configuracion pycoritas
from src.project import task_init
import pyspark.sql.functions as F
import datetime
import pytz
from dateutil.relativedelta import relativedelta
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
volumen_desplazado_table = f"commercial_prd.facturacion_public.volumen_desplazado"
# ESCRITURA
mdi_regalias_volumen_desplazado_historico_table = f"commercial_{conf.env}.cliente_private.mdi_regalias_volumen_desplazado_historico"

# COMMAND ----------

# se parametrizan los meses hacia atras que se procesaran
# El valor que se manipula hace referencia a dias, por esto el valor minimo se ajusta al primer dia del mes de la cantidad de meses hacia atras que se indicaron
# por default esta en 2 indicando que se procesa el mes en curso y dos meses anteriores completos

MESES_DEL_PASADO_A_PROCESAR = 2

# Set date parameters directly instead of using widgets
default_max_date = datetime.datetime.now(pytz.timezone("America/Guatemala"))
default_min_date = (default_max_date - relativedelta(months=MESES_DEL_PASADO_A_PROCESAR)).replace(day=1)

min_date_dt = default_min_date.date()
min_date_str = min_date_dt.strftime("%Y-%m-%d")
max_date_str = default_max_date.strftime("%Y-%m-%d")
max_date_dt = datetime.datetime.strptime(max_date_str, "%Y-%m-%d").date()

print(f"Procesando historico de facturacion de {min_date_dt} a {max_date_dt}")

# COMMAND ----------

# Crear lista de sociedades basado en el archivo de parametros
LISTA_SOCIEDADES_COMERCIAL = [str(soc) for soc in conf.lista_sociedades_comercial]

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
regalias_volumen_desplazado_df = (
    spark.table(volumen_desplazado_table)
    .filter(
        (F.col("sociedad_de_ventas_id").isin(LISTA_SOCIEDADES_COMERCIAL)) &
        (F.col("fecha_factura_dt").between(min_date_str, max_date_str))
    )
    .select(
        "cliente_id",
        "fecha_factura_dt",
        "cajas_fisicas_val",
        "transaccion_cd",
        "tipo_regalia_cd"
    )
    .withColumn("periodo_mes_dt", F.to_date(F.date_trunc("month", F.col("fecha_factura_dt"))))
    .withColumn("cajas_fisicas_desplazadas_val", F.col("cajas_fisicas_val"))
    .withColumn(
        "cajas_fisicas_regalias_val",
        F.when(F.col("transaccion_cd") == "regalias", F.col("cajas_fisicas_val")).otherwise(F.lit(0))
    )
    .withColumn(
        "cajas_fisicas_bonificacion_val",
        F.when(
            (F.col("transaccion_cd") == "regalias") & (F.col("tipo_regalia_cd") == "BONIF"),
            F.col("cajas_fisicas_val")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "cajas_fisicas_promocion_val",
        F.when(
            (F.col("transaccion_cd") == "regalias") & (F.col("tipo_regalia_cd") == "PROMO"),
            F.col("cajas_fisicas_val")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "cajas_fisicas_cortesia_val",
        F.when(
            (F.col("transaccion_cd") == "regalias") & (F.col("tipo_regalia_cd") == "CORTE"),
            F.col("cajas_fisicas_val")
        ).otherwise(F.lit(0))
    )
    .groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        *[
            F.sum(c).alias(c)
            for c in [
                "cajas_fisicas_desplazadas_val",
                "cajas_fisicas_regalias_val",
                "cajas_fisicas_bonificacion_val",
                "cajas_fisicas_promocion_val",
                "cajas_fisicas_cortesia_val",
            ]
        ]
    )
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_regalias_volumen_desplazado_historico_table

write_to_datalake(
    regalias_volumen_desplazado_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"periodo_mes_dt BETWEEN '{min_date_str}' AND '{max_date_str}'")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
)
