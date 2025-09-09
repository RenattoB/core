# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
import time
import datetime
import pytz
from dateutil.relativedelta import relativedelta
from concurrent.futures import ThreadPoolExecutor
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
indicadores_facturacion_table = f"commercial_prd.pedido_sugerido_public.indicadores_facturacion"
indicadores_facturacion_digital_table = f"commercial_prd.pedido_sugerido_public.indicadores_facturacion_digital"
indicadores_detalle_materiales_mostrados_table = f"commercial_prd.pedido_sugerido_public.indicadores_detalle_materiales_mostrados"
indicadores_pedidos_mostrados_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_mostrados"
indicadores_pedidos_mostrados_y_con_compra_digital_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_mostrados_y_con_compra_digital"
indicadores_pedidos_con_compra_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_con_compra"
indicadores_detalle_materiales_con_compra_table = f"commercial_prd.pedido_sugerido_public.indicadores_detalle_materiales_con_compra"

# COMMAND ----------

# Se crean listas que se usarán luego

LISTA_INDICADORES_MATERIALES_CON_COMPRA = [
    "materiales_con_compra_ps_no_digital_val",
    "materiales_con_compra_ps_recurrente_no_digital_val",
    "materiales_con_compra_ps_potenciador_no_digital_val",
    "materiales_con_compra_ps_estrategico_no_digital_val",
    "materiales_con_compra_minima_ps_no_digital_val",
    "materiales_con_compra_minima_ps_recurrente_no_digital_val",
    "materiales_con_compra_minima_ps_potenciador_no_digital_val",
    "materiales_con_compra_minima_ps_estrategico_no_digital_val",
]

LISTA_INDICADORES_MATERIALES_MOSTRADOS = [
    "materiales_mostrados_ps_no_digital_val",
    "materiales_mostrados_ps_recurrente_no_digital_val",
    "materiales_mostrados_ps_potenciador_no_digital_val",
    "materiales_mostrados_ps_estrategico_no_digital_val",
]

# COMMAND ----------

# Agrupación a nivel de mes
df_mensual = []

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se genera un dataframe con la agregacion a nivel de cliente y mes de entrega para los indicadores de cajas y facturacion

df_mensual.append(
    (
        (
            spark.table(indicadores_facturacion_table)
            .groupBy("cliente_id", "periodo_mes_entrega_dt")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in [
                        "cajas_fisicas_ps_no_digital_val",
                        "facturacion_neta_sin_impuesto_ps_no_digital_val",
                    ]
                ]
            )
            .withColumnRenamed("periodo_mes_entrega_dt", "periodo_mes_dt")
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_facturacion_mensual",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se genera un dataframe con la agregacion a nivel de cliente y mes de entrega para los indicadores de cajas y facturacion digital

df_mensual.append(
    (
        (
            spark.table(indicadores_facturacion_digital_table)
            .groupBy("cliente_id", "periodo_mes_entrega_dt")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in [
                        "cajas_fisicas_ps_digital_val",
                        "facturacion_neta_sin_impuesto_ps_digital_val",
                    ]
                ]
            )
            .withColumnRenamed("periodo_mes_entrega_dt", "periodo_mes_dt")
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_facturacion_digital_mensual",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se hace la agregacion a nivel de cliente y mes de los indicadores de materiales mostrados

df_mensual.append(
    (
        (
            spark.table(indicadores_detalle_materiales_mostrados_table)
            .groupBy("cliente_id", "periodo_mes_dt")
            .agg(*[F.sum(c).alias(c) for c in LISTA_INDICADORES_MATERIALES_MOSTRADOS])
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_materiales_mostrados_mensual",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se hace una agregacion a nivel de cliente y mes de los pedidos donde se mostro pedido sugerido

df_mensual.append(
    (
        (
            spark.table(indicadores_pedidos_mostrados_table)
            .groupBy("cliente_id", "periodo_mes_dt")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in [
                        "pedidos_mostrados_ps_no_digital_val",
                    ]
                ]
            )
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_pedidos_mostrados_mensual",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se hace una agregacion a nivel de cliente y mes de los pedidos donde se mostro y compro pedido sugerido de forma digital

df_mensual.append(
    (
        (
            spark.table(indicadores_pedidos_mostrados_y_con_compra_digital_table)
            .groupBy("cliente_id", "periodo_mes_dt")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in [
                        "pedidos_mostrados_ps_digital_val",
                        "pedidos_con_compra_ps_digital_val",
                        "pedidos_con_compra_ps_recurrente_digital_val",
                        "pedidos_con_compra_ps_potenciador_digital_val",
                    ]
                ]
            )
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_pedidos_mostrados_y_con_compra_digital",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se hace una agregacion a nivel de cliente y mes de los pedidos con compra

df_mensual.append(
    (
        (
            spark.table(indicadores_pedidos_con_compra_table)
            .groupBy("cliente_id", "periodo_mes_dt")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in [
                        "pedidos_con_compra_ps_no_digital_val",
                        "pedidos_con_compra_ps_recurrente_no_digital_val",
                        "pedidos_con_compra_ps_potenciador_no_digital_val",
                        "pedidos_con_compra_ps_estrategico_no_digital_val",
                        "pedidos_con_compra_ps_dos_etiquetas_no_digital_val",
                        "pedidos_con_compra_minima_ps_no_digital_val",
                        "pedidos_con_compra_minima_ps_recurrente_no_digital_val",
                        "pedidos_con_compra_minima_ps_potenciador_no_digital_val",
                        "pedidos_con_compra_minima_ps_estrategico_no_digital_val",
                        "pedidos_con_compra_minima_ps_dos_etiquetas_no_digital_val",
                    ]
                ]
            )
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_pedidos_con_compra_mensual",
    )
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias
# se hace la agregacion a nivel de cliente y mes de los indicadores de materiales con compra

df_mensual.append(
    (
        (
            spark.table(indicadores_detalle_materiales_con_compra_table)
            .groupBy("cliente_id", "periodo_mes_dt")
            .agg(*[F.sum(c).alias(c) for c in LISTA_INDICADORES_MATERIALES_CON_COMPRA])
            .repartition(F.col("cliente_id"))
        ),
        "mdi_pedido_sugerido_materiales_con_compra_mensual",
    )
)

# COMMAND ----------

# Funciones para escribir cada tabla
def write_table(df, table_name):
    catalog = f"commercial_{conf.env}"
    schema = "cliente_private"
    table_full_name = f"{catalog}.{schema}.{table_name}"

    write_to_datalake(
        df,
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

def optimize_table(table_name):
    catalog = f"commercial_{conf.env}"
    schema = "cliente_private"
    table_full_name = f"{catalog}.{schema}.{table_name}"
    spark.sql(f"OPTIMIZE {table_full_name} ZORDER BY (cliente_id)")

# Ejecutar escrituras en paralelo
with ThreadPoolExecutor(max_workers=3) as executor:
    futures = []
    for i, (df, table_name) in enumerate(df_mensual):
        futures.append(executor.submit(write_table, df, table_name))
        time.sleep(1)  # Pequeño delay para evitar colisiones de delta_log/metastore

    # Esperar a que todas las escrituras terminen
    for future in futures:
        future.result()

# Ejecutar optimizaciones en paralelo
with ThreadPoolExecutor(max_workers=3) as executor:
    futures = []
    for _, table_name in df_mensual:
        futures.append(executor.submit(optimize_table, table_name))

    # Esperar a que todas las optimizaciones terminen
    for future in futures:
        future.result()
