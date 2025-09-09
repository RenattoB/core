# Databricks notebook source

# COMMAND ----------

# configuracion pycoritas
from src.project import task_init
import pyspark.sql.functions as F
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
pepsichat_data_comercial_table = f"commercial_prd.pepsichat_public.data_comercial"
segmentacion_madurez_digital_historica_table = f"commercial_prd.pepsichat_private.segmentacion_madurez_digital_historica"
# ESCRITURA
mdi_pepsichat_table = f"commercial_{conf.env}.cliente_private.mdi_pepsichat"

# COMMAND ----------

# Optimización: Seleccionar solo columnas necesarias y aplicar filtros temprano
df_pepsichat = (
    spark.table(pepsichat_data_comercial_table)
    .select(
        "cliente_id",
        "cierre_mes_dt",
        "enrolamiento_pc_flag",
        "mensajes_con_error_val",
        "mensajes_enviados_val",
        "mensajes_recibidos_val",
        "mensajes_leidos_val",
        "mensajes_con_interaccion_val",
        "mensajes_con_aceptacion_val",
        "mensajes_con_pedido_val",
        "respuesta_nps_si_val",
        "respuesta_nps_no_val",
        "respuesta_nps_interaccion_val",
        "mensajes_nps_enviados_val",
        "comprobantes_generados_val",
        "mau_sin_compra_flag",
        "mau_con_compra_flag"
    )
    .withColumn("periodo_mes_dt", F.to_date(F.date_trunc("month", F.col("cierre_mes_dt")), "yyyy-MM-dd"))
    .drop("cierre_mes_dt")
)

# Optimización: Seleccionar solo columnas necesarias y aplicar filtros temprano
df_madurez_digital = (
    spark.table(segmentacion_madurez_digital_historica_table)
    .select(
        "cliente_id",
        "periodo_mes_dt",
        "porcentaje_facturacion_digital_ponderado_u3m_val",
        "porcentaje_pedidos_digital_ponderado_u3m_val",
        "segmentacion_madurez_digital_mes_actual_cat",
        "segmentacion_madurez_digital_u3m_cat"
    )
    .dropDuplicates(["cliente_id", "periodo_mes_dt"])
)

# Optimización: Repartición por clave de join
df_pepsichat = (
    df_pepsichat
    .join(
        df_madurez_digital.repartition(F.col("cliente_id")),
        on=["cliente_id", "periodo_mes_dt"],
        how="left"
    )
    .select(
        F.col("cliente_id"),
        F.col("periodo_mes_dt"),
        F.col("enrolamiento_pc_flag"),
        F.col("mensajes_con_error_val"),
        F.col("mensajes_enviados_val"),
        F.col("mensajes_recibidos_val"),
        F.col("mensajes_leidos_val"),
        F.col("mensajes_con_interaccion_val"),
        F.col("mensajes_con_aceptacion_val"),
        F.col("mensajes_con_pedido_val"),
        F.col("respuesta_nps_si_val"),
        F.col("respuesta_nps_no_val"),
        F.col("respuesta_nps_interaccion_val"),
        F.col("mensajes_nps_enviados_val"),
        F.col("comprobantes_generados_val"),
        F.col("mau_sin_compra_flag"),
        F.col("mau_con_compra_flag"),
        F.coalesce(F.col("porcentaje_facturacion_digital_ponderado_u3m_val"), F.lit(0)).cast("double").alias("porcentaje_facturacion_digital_ponderado_u3m_val"),
        F.coalesce(F.col("porcentaje_pedidos_digital_ponderado_u3m_val"), F.lit(0)).cast("double").alias("porcentaje_pedidos_digital_ponderado_u3m_val"),
        F.col("segmentacion_madurez_digital_mes_actual_cat"),
        F.col("segmentacion_madurez_digital_u3m_cat")
    )
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_pepsichat_table

write_to_datalake(
    df_pepsichat,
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
