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
maestro_facturacion_table = f"silver_prd.cbc_master.maestro_facturacion_latest"
# ESCRITURA
mdi_fecha_primer_ultimo_pedido_historico_table = f"commercial_{conf.env}.cliente_private.mdi_fecha_primer_ultimo_pedido_historico"

# COMMAND ----------

# la parte de fechas de primer y ultimo pedido se trabaja en un notebook separado por la complejidad de incrementalizar sobre este dato
# se crean campos con la data unicamente de fecha_pedido_dt en el caso de motivo de pedido digital y otro campo con el resto de motivos de pedido
# se agrupa a nivel cliente tomando el minimo/maximo para primer/ultimo pedido de cada una de estas clasificaciones

# Optimización: Aplicar filtros temprano y seleccionar solo columnas necesarias
fechas_pedidos_df = (
    spark.table(maestro_facturacion_table)
    .filter(F.col("sociedad_de_ventas_id").isin([str(soc) for soc in conf.lista_sociedades_comercial]))
    .select(
        "cliente_id",
        "fecha_pedido_dt",
        "motivo_pedido_cd"
    )
    .withColumn(
        "fecha_pedido_digital_dt",
        F.when(
            F.col("motivo_pedido_cd").isin([str(motivo) for motivo in conf.lista_motivos_pedido_digital]), 
            F.col("fecha_pedido_dt")
        ).otherwise(F.lit(None)),
    )
    .withColumn(
        "fecha_pedido_no_digital_dt",
        F.when(
            F.col("fecha_pedido_digital_dt").isNull(),
            F.col("fecha_pedido_dt"),
        ).otherwise(F.lit(None)),
    )
    .groupBy("cliente_id")
    .agg(
        F.min("fecha_pedido_dt").alias("primer_pedido_dt"),
        F.min("fecha_pedido_digital_dt").alias("primer_pedido_digital_dt"),
        F.min("fecha_pedido_no_digital_dt").alias("primer_pedido_no_digital_dt"),
        F.max("fecha_pedido_dt").alias("ultimo_pedido_dt"),
        F.max("fecha_pedido_digital_dt").alias("ultimo_pedido_digital_dt"),
        F.max("fecha_pedido_no_digital_dt").alias("ultimo_pedido_no_digital_dt")
    )
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_fecha_primer_ultimo_pedido_historico_table

write_to_datalake(
    fechas_pedidos_df,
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
