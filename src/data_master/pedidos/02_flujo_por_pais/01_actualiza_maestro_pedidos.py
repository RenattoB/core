# Databricks notebook source

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pyspark.sql.types import StringType
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
DATA_LAKE_URI = conf.dls.dls_uri
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
INTEGRATIONS_CATALOG = conf.integrations_catalog
country_cd = conf.country_cd
pedidos_integrado = f"{conf.silver.tables.pedidos_integrado}_{country_cd}"  # input
maestro_pedidos = (
    conf.silver.tables.maestro_pedidos
)  # output, ya tiene ${country} en el conf

# COMMAND ----------
# Determinamos si se va a procesar toda la data, o se hará un upsert
# Seteamos parametros

if conf.facturacion_full_run:
    full_run = True
    min_date_str = "2000-01-01"
else:
    full_run = False

# COMMAND ----------
# Leemos las tablas que vamos a procesar

maestro_pedidos_df = latest_by_str(
    spark.table(pedidos_integrado).distinct(),
    col="fecha_ejecucion_dt",
    drop_col=False,
)

# COMMAND ----------
# Casteo las columnas
maestro_pedidos_df = maestro_pedidos_df.select(
    F.col("fecha_ejecucion_dt").cast("string"),
    F.col("fuente_cd").cast("string"),
    F.col("pais_cd").cast("string"),
    F.col("pedido_id").cast("string"),
    F.col("sociedad_de_ventas_id").cast("string"),
    F.col("fecha_creacion_dt"),
    F.col("fecha_modificacion_dt"),
    F.col("fecha_creacion_dt").alias("fecha_documento_dt"),  # no existe AUDAT
    F.col("tipo_documento_comercial_cd").cast("string"),
    F.lit(None).cast(StringType()).alias("grupo_de_transaccion_cd"),  # TRVOG
    F.col("tipo_documento_de_venta_cd").cast("string"),
    F.col("motivo_pedido_cd").cast("string"),
    F.col("usuario_creacion_pedido_id").cast("string"),
    F.col("bloqueo_entrega_cd").cast("string"),
    F.col("venta_neta_orden_val").cast("double"),
    F.col("divisa_sociedad_cd").cast("string"),
    F.col("organizacion_de_ventas_id").cast("string"),
    F.col("canal_de_distribucion_cd").cast("string"),
    F.col("sector_cd").cast("string"),
    F.col("supervisor_ventas_id").cast("string"),
    F.col("oficina_de_ventas_id").cast("string"),
    F.to_date(F.lit(None).cast(StringType()), "yyyy-MM-dd").alias(
        "fecha_inicio_validez_dt"
    ),
    F.to_date(F.lit(None).cast(StringType()), "yyyy-MM-dd").alias(
        "fecha_fin_validez_dt"
    ),
    F.lit(None)
    .cast(StringType())
    .alias("numero_condicion_de_documento_val")
    .cast("long"),
    F.col("fecha_entrega_requerida_dt"),
    F.lit(None).cast(StringType()).alias("status_entrega_cd").cast("integer"),
    F.lit(None).cast(StringType()).alias("procedimiento_de_precios_id").cast("string"),
    F.lit(None).cast(StringType()).alias("tipo_facturacion_cd").cast("string"),
    F.lit(None).cast(StringType()).alias("concepto_de_busqueda_txt").cast("string"),
    F.lit(None).cast(StringType()).alias("numero_de_pedido_id").cast("string"),
    F.col("fecha_pedido_dt"),
    F.lit(None)
    .cast(StringType())
    .alias("nombre_responsable_tienda_txt")
    .cast("string"),
    F.lit(None)
    .cast(StringType())
    .alias("telefono_responsable_tienda_txt")
    .cast("string"),
    F.col("cliente_id").cast("string"),
    F.col("clasificacion_abc_cd").cast("string"),
    F.col("canal_cd").cast("string"),
    F.col("grupo_clientes_3_cd").cast("string"),
    F.col("subcanal_cd").cast("string"),
    F.col("etiqueta_cd").cast("string"),
    F.lit(None).cast(StringType()).alias("sociedad_de_control_id").cast("string"),
    F.lit(None).cast(StringType()).alias("area_de_control_creditos_id").cast("string"),
    F.lit(None).cast(StringType()).alias("cuenta_cliente_id").cast("string"),
    F.lit(None)
    .cast(StringType())
    .alias("grupo_de_creditos_del_cliente_id")
    .cast("string"),
    F.lit(None)
    .cast(StringType())
    .alias("grupo_responsable_creditos_id")
    .cast("string"),
    F.lit(None).cast(StringType()).alias("credito_clase_de_riesgos_cd").cast("string"),
    F.col("divisa_cd").cast("string"),
    F.lit(None)
    .cast(StringType())
    .alias("divisa_area_control_creditos_cd")
    .cast("string"),
    F.to_date(F.lit(None).cast(StringType()), "yyyy-MM-dd").alias(
        "fecha_de_liberacion_por_credito_dt"
    ),
    F.lit(None).cast(StringType()).alias("credito_liberado_val").cast("double"),
    F.lit(None)
    .cast(StringType())
    .alias("jerarquia_determinacion_precio_cd")
    .cast("string"),
    F.col("documento_de_ventas_anterior_id").cast("long"),
    F.lit(None).cast(StringType()).alias("documento_referencia_id").cast("long"),
    F.lit(None).cast(StringType()).alias("pedido_del_cliente_id").cast("long"),
    F.col("documento_comercial_anterior_cd").cast("string"),
    F.lit(None)
    .cast(StringType())
    .alias("version_del_documento_de_ventas_val")
    .cast("long"),
    F.col("documento_entrega_original_id").cast("string"),
).distinct()

# COMMAND ----------
# tomamos la máxima fecha de creación de pedido, para evitar duplicados porque a veces la operación
# mete un SKU más al pedido un día después, y entonces tienes 2 filas con distinta fecha_creacion_dt para el mismo pedido_id
window_fecha = Window.partitionBy(F.col("pedido_id")).orderBy(
    F.col("fecha_creacion_dt").desc_nulls_last(),
    F.col("fecha_modificacion_dt").desc_nulls_last(),
)
maestro_pedidos_df = maestro_pedidos_df.withColumn(
    "ultimo_registro_flag", F.row_number().over(window_fecha)
)
maestro_pedidos_df = maestro_pedidos_df.filter(F.col("ultimo_registro_flag") == 1)
maestro_pedidos_df = maestro_pedidos_df.drop("ultimo_registro_flag")

# COMMAND ----------
# verificamos que fecha_pedido_dt no quede vacío
maestro_pedidos_df = maestro_pedidos_df.withColumn(
    "fecha_pedido_dt",
    F.when(F.col("fecha_pedido_dt").isNull(), F.col("fecha_creacion_dt")).otherwise(
        F.col("fecha_pedido_dt")
    ),
).withColumn(
    "fecha_pedido_dt",
    F.when(F.col("fecha_pedido_dt").isNull(), F.col("fecha_modificacion_dt")).otherwise(
        F.col("fecha_pedido_dt")
    ),
)

# COMMAND ----------
# Ahora quitamos los duplicados y nos quedamos con la última foto del pedido
maestro_pedidos_df = maestro_pedidos_df.withColumn(
    "fecha_evaluacion_dt",
    F.when(
        F.col("fecha_modificacion_dt").isNull(), F.col("fecha_creacion_dt")
    ).otherwise(F.col("fecha_modificacion_dt")),
)  # se toma como ERDAT(creacion) la fecha de modificacion para los registros que no tengan fecha de modificacion (AEDAT)

window_fecha = Window.partitionBy(F.col("pedido_id")).orderBy(
    F.col("fecha_evaluacion_dt").desc()
)
maestro_pedidos_df = maestro_pedidos_df.withColumn(
    "ultimo_registro_flag", F.row_number().over(window_fecha)
)
maestro_pedidos_df = maestro_pedidos_df.filter(F.col("ultimo_registro_flag") == 1)
maestro_pedidos_df = maestro_pedidos_df.drop("ultimo_registro_flag")


# COMMAND ----------
# Guardamos la tabla por país para facilitar los filtros en el maestro de facturación
# Usamos ClusterBy, que debería ser superior a usar particiones normales
# Nota: si se cambian las llaves del cluster, se debe correr un alter table:
# display(
#    spark.sql(
#        f"ALTER TABLE {table_name} CLUSTER BY (x) "
#    )
# )

# Hacemos un condicional, si es una ejecución completa, guardamos toda la tabla.

path_core_pedidos = resolve_full_table_path(maestro_pedidos)
print(f"Writing {maestro_pedidos} in {path_core_pedidos}")

if full_run:
    try:
        # Intenta leer la tabla por si no existe
        df_facturacion_historico = spark.table(maestro_pedidos)
        display(
            spark.sql(
                f"ALTER TABLE {maestro_pedidos} CLUSTER BY (organizacion_de_ventas_id, fecha_creacion_dt) "
            )
        )
    # read initial data with delta conector directly
    except AnalysisException:
        print(
            f"La tabla {maestro_pedidos} no existe. No se modificarán las llaves de clustering"
        )
    write_to_datalake(
        maestro_pedidos_df,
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
        full_table_name=maestro_pedidos,
        full_table_path=path_core_pedidos,
    )
    # Optimizar tabla
    spark.sql(f"OPTIMIZE {maestro_pedidos}")
else:
    df_maestro_pedidos_historico = DeltaTable.forName(spark, maestro_pedidos)
    # hacemos un upsert a cada tabla por país
    df_maestro_pedidos_historico.alias("target").merge(
        maestro_pedidos_df.alias("source"),
        f"""
        source.pedido_id = target.pedido_id 
        AND source.organizacion_de_ventas_id = target.organizacion_de_ventas_id
        AND source.fecha_ejecucion_dt >= target.fecha_ejecucion_dt 
        """,
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
