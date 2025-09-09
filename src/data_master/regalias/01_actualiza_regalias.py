# Databricks notebook source

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pyspark.sql.utils import AnalysisException
from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
country_cd = conf.country_cd
maestro_regalias = conf.silver.tables.maestro_regalias
maestro_pedidos_ampliado = conf.silver.tables.maestro_pedidos_ampliado
zdsd_regalias = conf.bronze.tables.zdsd_regalias
documentos_regalias = list(conf.documentos_regalias)
# COMMAND ----------
if conf.facturacion_full_run:
    full_run = True
else:
    full_run = False
# COMMAND ----------
maestro_pedidos_df = latest_by_str(
    spark.table(maestro_pedidos_ampliado)
    .filter(F.col("tipo_documento_de_venta_cd").isin(documentos_regalias))
    .distinct(),
    col="fecha_ejecucion_dt",
    drop_col=False,
)

zdsd_regalias_df = (
    spark.table(zdsd_regalias)
    .select(
        F.col("VKAUS").alias("tipo_utilizacion_cd"),
        (
            F.when(F.col("ES_BONIFICACION") == "X", F.lit("BONIF"))
            .when(F.col("ES_CORTESIA") == "X", F.lit("CORTE"))
            .when(F.col("ES_PROMOCION") == "X", F.lit("PROMO"))
            .otherwise("REGALIA")
        ).alias("tipo_regalia_cd"),
    )
    .distinct()
)
# COMMAND ----------
maestro_regalias_df = maestro_pedidos_df.select(
    F.lit(None).cast("string").alias("factura_id"),
    F.col("tipo_documento_de_venta_cd"),
    F.col("fecha_factura_dt").cast("string"),
    F.col("fecha_creacion_dt"),
    F.col("fecha_modificacion_dt"),
    F.col("cliente_id"),
    F.col("tipo_utilizacion_cd"),
    F.col("motivo_pedido_cd"),
    F.col("material_principal_id"),
    F.col("unidades_qty").cast("int"),
    F.col("cajas_fisicas_val").cast("double"),  # Revisar
    F.col("cajas_8oz_val").cast("double"),  # Revisar
    F.col("pedido_id").alias("documento_ventas_id"),
    F.col("pedido_id").alias("documento_de_ventas_anterior_id"),
    F.when(F.col("material_id").isNull(), F.col("material_principal_id"))
    .otherwise(F.col("material_id"))
    .alias("material_id"),
    F.col("sector_cd"),
    F.col("planta_cd"),
    F.col("supervisor_ventas_id"),
    F.col("oficina_de_ventas_id"),
    F.col("canal_de_distribucion_cd"),
    F.col("ruta_entrega_id"),
    F.col("organizacion_de_ventas_id"),
    F.col("sociedad_de_ventas_id"),
    F.lit(None).cast("string").alias("centro_de_costo_id"),
    F.lit(None).cast("string").alias("centro_de_beneficio_id"),
    F.col("posicion_id"),
    F.dayofweek("fecha_creacion_dt").alias("dia_semana_cd"),
    F.month("fecha_creacion_dt").alias("mes_cd"),
    F.col("status_txt"),
)
# COMMAND ----------
maestro_regalias_silver_df = maestro_regalias_df.join(
    zdsd_regalias_df, "tipo_utilizacion_cd", "inner"
)

# COMMAND ----------
path_core_regalias = resolve_full_table_path(maestro_regalias)
print(f"Writing {maestro_regalias} in {path_core_regalias}")

if full_run:
    try:
        # Intenta leer la tabla por si no existe
        df_maestro_regalias_historico = spark.table(maestro_regalias)
        display(
            spark.sql(
                f"ALTER TABLE {maestro_regalias} CLUSTER BY (organizacion_de_ventas_id, fecha_creacion_dt) "
            )
        )
    # read initial data with delta conector directly
    except AnalysisException:
        print(
            f"La tabla {maestro_regalias} no existe. No se modificarán las llaves de clustering"
        )
    write_to_datalake(
        maestro_regalias_silver_df,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("mergeSchema", "true")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
            .clusterBy(
                "organizacion_de_ventas_id",
                "fecha_creacion_dt",
            )
        ),
        full_table_name=maestro_regalias,
        full_table_path=path_core_regalias,
    )

    spark.sql(f"OPTIMIZE {maestro_regalias}")
else:
    df_maestro_regalias_historico = DeltaTable.forName(spark, maestro_regalias)
    # hacemos un upsert a cada tabla por país
    df_maestro_regalias_historico.alias("target").merge(
        maestro_regalias_silver_df.alias("source"),
        f"""
        source.documento_ventas_id = target.documento_ventas_id
        AND source.organizacion_de_ventas_id = target.organizacion_de_ventas_id
        AND source.fecha_creacion_dt >= target.fecha_creacion_dt
        AND source.material_principal_id = target.material_principal_id
        AND (
            source.material_id = target.material_id OR
            (source.material_id IS NULL AND target.material_id IS NULL)
        )
        AND (
            source.posicion_id = target.posicion_id OR
            (source.posicion_id IS NULL AND target.posicion_id IS NULL)
        )
        """,
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
