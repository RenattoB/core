# Databricks notebook source

# COMMAND ----------

# configuracion pycoritas
from src.project import task_init
import pyspark.sql.functions as F
from pyspark.sql import Window
from datetime import datetime
import pytz
from dateutil.relativedelta import relativedelta
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from src.utils.tz import get_current_date

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
trade_spend_table = f"commercial_prd.facturacion_public.trade_spend"
# ESCRITURA
mdi_trade_spend_historico_table = f"commercial_{conf.env}.cliente_private.mdi_trade_spend_historico"

# COMMAND ----------

# Crear lista de sociedades basado en el archivo de parametros
LISTA_SOCIEDADES_COMERCIAL = [str(soc) for soc in conf.lista_sociedades_comercial]

# COMMAND ----------
# Set date parameters
min_date_str = "2019-01-01"
max_date_str = get_current_date().replace(day=1).strftime("%Y-%m-%d")

print(f"Procesando historico desde: {min_date_str} a {max_date_str}")

# COMMAND ----------

# Se generar el dataframe clientes_meses para los periodos comprendidos desde el 2019-01-01(a partir de esta fecha comienza a registrar un volumen importante de registos) hasta el periodo actual, de esta forma cuando se haga el join con el dataframe trade spend se generaran filas para los clientes que no han tenido registro en un periodo especifico.

# Optimización: Seleccionar solo columnas necesarias
df_trade_spend_clientes = (
    spark.table(trade_spend_table)
    .select("cliente_id")
    .distinct()
)

min_date_dt = datetime.strptime(min_date_str, "%Y-%m-%d")
max_date_dt = datetime.strptime(max_date_str, "%Y-%m-%d")
meses_range = [
    (min_date_dt + relativedelta(months=+i)).strftime("%Y-%m-01")
    for i in range((max_date_dt.year - min_date_dt.year) * 12 + max_date_dt.month - min_date_dt.month + 1)
]

# Optimización: Usar broadcast join para tablas pequeñas
df_clientes_meses = (
    spark.createDataFrame(meses_range, F.StringType())
    .withColumnRenamed("value", "periodo_mes_dt")
    .withColumn("periodo_mes_dt", F.to_date("periodo_mes_dt"))
    .crossJoin(F.broadcast(df_trade_spend_clientes))
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
trade_spend_base_df = (
    spark.table(trade_spend_table)
    .filter(F.col("sociedad_de_ventas_id").isin(LISTA_SOCIEDADES_COMERCIAL))
    .select(
        "cliente_id",
        "fecha_factura_dt",
        "ingreso_referencia_pais_sin_impuesto_val",
        "ingreso_oficina_sin_impuesto_val",
        "monto_descuento_val",
        "monto_regalia_val",
        "tipo_utilizacion_cd"
    )
    .withColumn("periodo_mes_dt", F.to_date(F.date_trunc("month", F.col("fecha_factura_dt"))))
    .withColumn(
        "trade_spend_loyalty_val",
        F.when(F.col("tipo_utilizacion_cd").isin("630", "305"), F.col("monto_regalia_val")).otherwise(F.lit(0))
    )
    .drop("tipo_utilizacion_cd")
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear estratégicamente
df_clientes_meses.cache()

windowSpec3 = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-3, -1)
windowSpec12 = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-12, -1)

# Optimización: Repartición por clave de agrupación
trade_spend_df = (
    df_clientes_meses
    .join(
        trade_spend_base_df,
        ["cliente_id", "periodo_mes_dt"],
        "left_outer"
    )
    .na.fill(0)
    .groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        *[
            F.sum(col).alias(col)
            for col in [
                "ingreso_referencia_pais_sin_impuesto_val",
                "ingreso_oficina_sin_impuesto_val",
                "monto_descuento_val",
                "monto_regalia_val",
                "trade_spend_loyalty_val",
            ]
        ]
    )
    .withColumn("trade_spend_val", F.col("monto_descuento_val") + F.col("monto_regalia_val"))
    .withColumn(
        "ingreso_final_val",
        F.when(
            F.col("ingreso_referencia_pais_sin_impuesto_val") < F.col("ingreso_oficina_sin_impuesto_val"),
            F.col("ingreso_oficina_sin_impuesto_val"),
        ).otherwise(F.col("ingreso_referencia_pais_sin_impuesto_val")),
    )
    .withColumn("trade_spend_u3m_val", F.sum("trade_spend_val").over(windowSpec3))
    .withColumn("trade_spend_u12m_val", F.sum("trade_spend_val").over(windowSpec12))
    .withColumn("trade_spend_loyalty_u3m_val", F.sum("trade_spend_loyalty_val").over(windowSpec3))
    .withColumn("trade_spend_loyalty_u12m_val", F.sum("trade_spend_loyalty_val").over(windowSpec12))
    .withColumn("ingreso_total_u3m_val", F.sum("ingreso_final_val").over(windowSpec3))
    .withColumn("ingreso_total_u12m_val", F.sum("ingreso_final_val").over(windowSpec12))
    .withColumn(
        "porcentaje_trade_spend_val",
        F.round((F.col("trade_spend_val") / F.col("ingreso_final_val")) * 100, 2),
    )
    .withColumn(
        "porcentaje_trade_spend_u3m_val",
        F.round((F.col("trade_spend_u3m_val") / F.col("ingreso_total_u3m_val") * 100), 2),
    )
    .withColumn(
        "porcentaje_trade_spend_u12m_val",
        F.round((F.col("trade_spend_u12m_val") / F.col("ingreso_total_u12m_val") * 100), 2),
    )
    .withColumn(
        "porcentaje_trade_spend_loyalty_val",
        F.round((F.col("trade_spend_loyalty_val") / F.col("ingreso_final_val")) * 100, 2),
    )
    .withColumn(
        "porcentaje_trade_spend_loyalty_u3m_val",
        F.round((F.col("trade_spend_loyalty_u3m_val") / F.col("ingreso_total_u3m_val") * 100), 2),
    )
    .withColumn(
        "porcentaje_trade_spend_loyalty_u12m_val",
        F.round((F.col("trade_spend_loyalty_u12m_val") / F.col("ingreso_total_u12m_val") * 100), 2),
    )
    .withColumn("trade_spend_prom_u3m_val", F.round(F.col("trade_spend_u3m_val") / 3, 2))
    .withColumn("trade_spend_prom_u12m_val", F.round(F.col("trade_spend_u12m_val") / 12, 2))
    .withColumn("trade_spend_loyalty_prom_u3m_val", F.round(F.col("trade_spend_loyalty_u3m_val") / 3, 2))
    .withColumn("trade_spend_loyalty_prom_u12m_val", F.round(F.col("trade_spend_loyalty_u12m_val") / 12, 2))
    .drop(
        *[
            "ingreso_final_val",
            "ingreso_total_u3m_val",
            "ingreso_total_u12m_val",
            "trade_spend_u3m_val",
            "trade_spend_u12m_val",
            "trade_spend_loyalty_u3m_val",
            "trade_spend_loyalty_u12m_val",
        ]
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear estratégicamente
trade_spend_df.cache()

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_trade_spend_historico_table

write_to_datalake(
    trade_spend_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("mergeSchema", "true")
        .option("overwriteSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
)

# COMMAND ----------

# Optimizar la tabla para mejorar el rendimiento de lectura
spark.sql(f"OPTIMIZE {table_full_name} ZORDER BY (cliente_id)")

# COMMAND ----------

# Liberar memoria de DataFrames cacheados
df_clientes_meses.unpersist()
trade_spend_df.unpersist()
