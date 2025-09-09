# Databricks notebook source

# COMMAND ----------

from src.project import task_init
from datetime import datetime
import pyspark.sql.functions as F
import pytz
from dateutil.relativedelta import relativedelta
from pyspark.sql.window import Window
from src.utils.tz import get_current_date
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
maestro_facturacion_table = f"silver_prd.cbc_master.maestro_facturacion_latest"
maestro_materiales_table = f"silver_prd.cbc_master.maestro_materiales"
# ESCRITURA
mdi_facturacion_portafolio_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_portafolio"

# COMMAND ----------

# Optimización: Seleccionar solo columnas necesarias y aplicar filtros temprano
df_facturacion = spark.table(maestro_facturacion_table)
df_materiales = spark.table(maestro_materiales_table)
df_facturacion_with_materiales = df_facturacion.join(df_materiales, "material_id")

# COMMAND ----------

tz = pytz.timezone("America/Guatemala")

if conf.min_date_str == "" or conf.max_date_str == "":
    max_date_filter_dt = get_current_date()
    max_date_dt = max_date_filter_dt.replace(day=1)
    min_date_dt = max_date_dt - relativedelta(months=1)
else:
    min_date_dt = tz.localize(
        datetime.strptime(conf.min_date_str, conf.default_date_format)
    ).replace(day=1)
    max_date_dt = tz.localize(
        datetime.strptime(conf.max_date_str, conf.default_date_format)
    ).replace(day=1)
    max_date_filter_dt = (max_date_dt + relativedelta(months=1)).replace(day=1) - relativedelta(days=1)

min_date_str = min_date_dt.strftime(conf.default_date_format)
max_date_str = max_date_dt.strftime(conf.default_date_format)

min_date_filter_dt = min_date_dt - relativedelta(months=12)
min_date_filter_str = min_date_filter_dt.strftime(conf.default_date_format)
max_date_filter_str = max_date_filter_dt.strftime(conf.default_date_format)

meses_range = [
    (min_date_filter_dt + relativedelta(months=+i)).strftime("%Y-%m-01")
    for i in range(
        (max_date_dt.year - min_date_filter_dt.year) * 12
        + max_date_dt.month
        - min_date_filter_dt.month
        + 1
    )
]

# Optimización: Aplicar filtros temprano y repartición por clave de join
df_facturacion_with_materiales = (
    df_facturacion_with_materiales
    .filter(F.col("fecha_factura_dt").between(min_date_filter_str, max_date_filter_str))
    .withColumn("periodo_mes_dt", F.to_date(F.date_format(F.col("fecha_factura_dt"), "yyyy-MM-01")))
    .repartition(F.col("cliente_id"))
)

windowSpec3 = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-3, -1)
windowSpec12 = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-12, -1)

# Optimización: Usar broadcast join para tablas pequeñas
clientes_unicos = df_facturacion.select("cliente_id").distinct()

df_facturacion_portafolio = (
    spark.createDataFrame(meses_range, F.StringType())
    .withColumnRenamed("value", "periodo_mes_dt")
    .withColumn("periodo_mes_dt", F.to_date("periodo_mes_dt"))
    .crossJoin(F.broadcast(clientes_unicos))
    .join(df_facturacion_with_materiales, ["cliente_id", "periodo_mes_dt"], "left_outer")
    .na.fill(0)
    .groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        *[
            F.sum(
                F.when(
                    F.col(valores[0].columna) == filtro, F.col("facturacion_neta_sin_impuesto_val")
                ).otherwise(0)
            ).alias(f"facturacion_{categoria.lower()}_{filtro.lower().replace(' ', '_').replace('-', '_')}_filtro")
            for categoria, valores in conf.portafolio.items()
            for filtro in valores[0].filtro
        ],
        F.sum("facturacion_neta_sin_impuesto_val").alias("facturacion_total_mes_actual"),
    )
    .withColumn("facturacion_total_u3m", F.sum("facturacion_total_mes_actual").over(windowSpec3))
    .withColumn("facturacion_total_u12m", F.sum("facturacion_total_mes_actual").over(windowSpec12))
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear estratégicamente
df_facturacion_portafolio.cache()

# COMMAND ----------

for categoria, valores in conf.portafolio.items():
    for filtro in valores[0].filtro:
        filtro_sanitizado = f"{categoria.lower()}_{filtro.lower().replace(' ', '_').replace('-', '_')}"
        df_facturacion_portafolio = (
            df_facturacion_portafolio.withColumn(
                f"facturacion_{filtro_sanitizado}_u3m",
                F.sum(f"facturacion_{filtro_sanitizado}_filtro").over(windowSpec3),
            )
            .withColumn(
                f"facturacion_{filtro_sanitizado}_u12m",
                F.sum(f"facturacion_{filtro_sanitizado}_filtro").over(windowSpec12),
            )
            .withColumn(
                f"porcentaje_facturacion_{filtro_sanitizado}_val",
                F.round(
                    (F.col(f"facturacion_{filtro_sanitizado}_filtro") / F.col("facturacion_total_mes_actual"))
                    * 100,
                    2,
                ),
            )
            .withColumn(
                f"porcentaje_facturacion_{filtro_sanitizado}_u3m_val",
                F.round(
                    (F.col(f"facturacion_{filtro_sanitizado}_u3m") / F.col("facturacion_total_u3m")) * 100,
                    2,
                ),
            )
            .withColumn(
                f"porcentaje_facturacion_{filtro_sanitizado}_u12m_val",
                F.round(
                    (F.col(f"facturacion_{filtro_sanitizado}_u12m") / F.col("facturacion_total_u12m")) * 100,
                    2,
                ),
            )
            .drop(f"facturacion_{filtro_sanitizado}_filtro")
            .drop(f"facturacion_{filtro_sanitizado}_filtro")
            .drop(f"facturacion_{filtro_sanitizado}_u3m")
            .drop(f"facturacion_{filtro_sanitizado}_u12m")
        )

df_facturacion_portafolio = (
    df_facturacion_portafolio.drop(F.col("facturacion_total_u3m"))
    .drop(F.col("facturacion_total_u12m"))
    .drop(F.col("facturacion_total_mes_actual"))
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_facturacion_portafolio_table

write_to_datalake(
    df_facturacion_portafolio,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .partitionBy("periodo_mes_dt")
        .option("partitionOverwriteMode", "dynamic")
        .option("mergeSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
)

# COMMAND ----------

# OPTIMIZE para mejorar rendimiento de consultas
spark.sql(f"OPTIMIZE {mdi_facturacion_portafolio_table} ZORDER BY (cliente_id)")

# Limpieza de caché para liberar recursos de memoria
df_facturacion_portafolio.unpersist()
