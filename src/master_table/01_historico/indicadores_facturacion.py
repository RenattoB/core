# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
import datetime
import pytz
import time
from concurrent.futures import ThreadPoolExecutor
from dateutil.relativedelta import relativedelta
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
maestro_facturacion_table = f"silver_prd.cbc_master.maestro_facturacion_latest"
# ESCRITURA
mdi_facturacion_historico_diario_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_historico_diario"
mdi_facturacion_historico_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_historico_mensual"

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

# Crear lista de motivos de pedido digitales y sociedades basado en el archivo de parametros
# en este caso que son usados dentro del query de sql se convierten a tupla para usarlo 

LISTA_MOTIVOS_PEDIDO_DIGITAL = [str(soc) for soc in conf.lista_motivos_pedido_digital]
LISTA_MOTIVOS_TELSELL = [str(soc) for soc in conf.lista_motivos_telsell_derivacion]
LISTA_SOCIEDADES_COMERCIAL = [str(soc) for soc in conf.lista_sociedades_comercial]

# COMMAND ----------

# Crear tabla base de facturacion, donde se añade campo de periodo mes, se diferencian los indicadores principales
# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano y seleccionar solo columnas necesarias

facturacion_base_df = (
    spark.table(maestro_facturacion_table)
    .filter(
        (F.col("sociedad_de_ventas_id").isin([str(soc) for soc in LISTA_SOCIEDADES_COMERCIAL])) &
        (F.col("rechazado_cd") == 0) &
        (F.col("fecha_factura_dt").between(min_date_str, max_date_str))
    )
    .withColumn("motivo_pedido_sin_nulls_cd", 
                F.when(F.col("motivo_pedido_cd").isNull(), F.lit("")).otherwise(F.col("motivo_pedido_cd")))
    .withColumn("periodo_mes_dt", F.to_date(F.date_trunc("month", F.col("fecha_factura_dt"))))
    .withColumn("cajas_fisicas_digital_val", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("cajas_fisicas_val")).otherwise(F.lit(0)))
    .withColumn("cajas_fisicas_no_digital_val", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("cajas_fisicas_val")).otherwise(F.lit(0)))
    .withColumn("facturacion_neta_sin_impuesto_digital_val", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("facturacion_neta_sin_impuesto_val")).otherwise(F.lit(0)))
    .withColumn("facturacion_neta_sin_impuesto_no_digital_val", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("facturacion_neta_sin_impuesto_val")).otherwise(F.lit(0)))
    .withColumn("facturacion_neta_sin_impuesto_telsell_val", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_TELSELL]), 
                       F.col("facturacion_neta_sin_impuesto_val")).otherwise(F.lit(0)))
    .withColumn("fecha_cliente_motivo", 
                F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd")))
    .withColumn("fecha_cliente_motivo_digital", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd"))).otherwise(F.lit(None)))
    .withColumn("fecha_cliente_motivo_no_digital", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd"))).otherwise(F.lit(None)))
    .withColumn("fecha_cliente", 
                F.concat(F.col("fecha_factura_dt"), F.col("cliente_id")))
    .withColumn("fecha_cliente_digital", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"))).otherwise(F.lit(None)))
    .withColumn("fecha_cliente_no_digital", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"))).otherwise(F.lit(None)))
    .withColumn("material_digital", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("material_id")).otherwise(F.lit(None)))
    .withColumn("material_no_digital", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.col("material_id")).otherwise(F.lit(None)))
    .withColumn("fecha_cliente_motivo_material", 
                F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd"), F.col("material_id")))
    .withColumn("fecha_cliente_motivo_material_digital", 
                F.when(F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd"), F.col("material_id"))).otherwise(F.lit(None)))
    .withColumn("fecha_cliente_motivo_material_no_digital", 
                F.when(~F.col("motivo_pedido_sin_nulls_cd").isin([str(motivo) for motivo in LISTA_MOTIVOS_PEDIDO_DIGITAL]), 
                       F.concat(F.col("fecha_factura_dt"), F.col("cliente_id"), F.col("motivo_pedido_sin_nulls_cd"), F.col("material_id"))).otherwise(F.lit(None)))
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear estratégicamente
facturacion_base_df.cache()

# COMMAND ----------

# Con la tabla base de facturacion con campos extra se agrupo a nivel de cliente y dia
# se hace para indicadores que son agregables a nivel de mes

facturacion_diario_df = (
    facturacion_base_df.groupBy("cliente_id", "fecha_factura_dt", "periodo_mes_dt")
    .agg(
        # generar suma de campos de cajas fisicas y facturacion neta sin impuesto
        *[
            F.sum(c).alias(c)
            for c in [
                "cajas_fisicas_val",
                "cajas_fisicas_digital_val",
                "cajas_fisicas_no_digital_val",
                "facturacion_neta_sin_impuesto_val",
                "facturacion_neta_sin_impuesto_digital_val",
                "facturacion_neta_sin_impuesto_no_digital_val",
                "facturacion_neta_sin_impuesto_telsell_val",
            ]
        ]
    )
    .withColumnRenamed("fecha_factura_dt", "fecha_dt")
    .repartition(F.col("cliente_id"))
    .cache()
)

# COMMAND ----------

# Con la tabla base de facturacion con campos extra se agrupo a nivel de cliente y mes y se crea indicadores extra

facturacion_mensual_df = (
    facturacion_base_df.groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        # se hacen las agregaciones generales que se usan luego para formar los demas campos
        # generar suma de campos de cajas fisicas y facturacion neta sin impuesto
        *[
            F.sum(c).alias(c)
            for c in [
                "cajas_fisicas_val",
                "cajas_fisicas_digital_val",
                "cajas_fisicas_no_digital_val",
                "facturacion_neta_sin_impuesto_val",
                "facturacion_neta_sin_impuesto_digital_val",
                "facturacion_neta_sin_impuesto_no_digital_val",
                "facturacion_neta_sin_impuesto_telsell_val",
            ]
        ],
        # generar conteo distintivo de fecha-cliente-motivo, fecha-cliente, material y fecha-cliente-motivo-material
        *[
            F.countDistinct(col).alias(col_alias)
            for col, col_alias in [
                ("fecha_cliente_motivo", "pedidos_val"),
                ("fecha_cliente_motivo_digital", "pedidos_digital_val"),
                ("fecha_cliente_motivo_no_digital", "pedidos_no_digital_val"),
                ("fecha_cliente", "entregas_val"),
                ("fecha_cliente_digital", "entregas_digital_val"),
                ("fecha_cliente_no_digital", "entregas_no_digital_val"),
                ("material_id", "materiales_distintos_val"),
                ("material_digital", "materiales_distintos_digital_val"),
                ("material_no_digital", "materiales_distintos_no_digital_val"),
                ("fecha_cliente_motivo_material", "conteo_materiales"),
                ("fecha_cliente_motivo_material_digital", "conteo_materiales_digital"),
                ("fecha_cliente_motivo_material_no_digital", "conteo_materiales_no_digital")
            ]
        ]
    )
    .repartition(F.col("cliente_id"))
    .cache()
)

# COMMAND ----------

# se crea lista de indicadores compuestos

LISTA_INDICADORES_FACTURACION_COMPUESTOS = dict(conf.lista_indicadores_facturacion_compuestos)

# COMMAND ----------

# se crean los campos compuestos y se eliminan columnas que ya no son necesarias 

facturacion_mensual_df = facturacion_mensual_df.selectExpr(
    "*",
    *(
        f"{numerador} / {denominador} AS {indicador}_val"
        for indicador, (numerador, denominador) in LISTA_INDICADORES_FACTURACION_COMPUESTOS.items()
    ),
)

# COMMAND ----------

# FUNCIONES DE ESCRITURA: diario y mensual

def write_diario():
    table_full_name = mdi_facturacion_historico_diario_table
    write_to_datalake(
        facturacion_diario_df,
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

def write_mensual():
    table_full_name = mdi_facturacion_historico_mensual_table
    write_to_datalake(
        facturacion_mensual_df,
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

# COMMAND ----------

# FUNCIONES DE OPTIMIZE + ZORDER

def optimize_diario():
    spark.sql(f"OPTIMIZE {mdi_facturacion_historico_diario_table} ZORDER BY (cliente_id)")

def optimize_mensual():
    spark.sql(f"OPTIMIZE {mdi_facturacion_historico_mensual_table} ZORDER BY (cliente_id)")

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
facturacion_base_df.unpersist()
facturacion_diario_df.unpersist()
facturacion_mensual_df.unpersist()
