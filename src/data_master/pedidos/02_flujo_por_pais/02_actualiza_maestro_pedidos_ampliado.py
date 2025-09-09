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
country_cd = conf.country_cd
pedidos_integrado = f"{conf.silver.tables.pedidos_integrado}_{country_cd}"  # input
maestro_pedidos_ampliado = (
    conf.silver.tables.maestro_pedidos_ampliado
)  # output, ya tiene ${country} en el conf
composicion_combos_table = conf.silver.tables.composicion_combos
maestro_materiales_table = conf.silver.tables.maestro_materiales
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

df_combos = (
    spark.read.table(composicion_combos_table)
    .filter(F.col("regalia_flag") == 0)
    .select(
        F.col("organizacion_de_ventas_id"),
        F.col("material_principal_id"),
        F.col("material_explosionado_id").alias("material_id"),
        F.col("unidades_por_combo_val"),
    )
)

df_materiales = spark.read.table(maestro_materiales_table).select(
    F.col("material_id").alias("material_principal_id"),
    F.col("material_consolidado_val").alias("cajas_consolidadas_val"),
    F.col("material_caja_fisica_val").alias("cajas_fisicas_val"),
    F.col("material_caja_8oz_val").alias("cajas_8oz_val"),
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
    F.col("fecha_pedido_dt").alias("fecha_documento_dt"),
    F.col("fecha_factura_dt"),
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
    F.col("material_principal_id").cast("string"),
    F.col("posicion_id").cast("string"),
    F.col("ruta_entrega_id").cast("string"),
    F.col("unidades_qty"),
    F.col("tipo_utilizacion_cd"),
    F.col("subtotal1_val"),
    F.col("subtotal2_val"),
    F.col("subtotal3_val"),
    F.col("subtotal5_val"),
    F.col("impuesto_orden_val"),
    F.col("ruta_preventa_id"),
    F.col("motivo_rechazo_id"),
    F.col("condicion_pago_cd"),
    F.col("planta_cd"),
    F.lit("CREADO").alias("status_txt"),
).distinct()

# COMMAND ----------
# tomamos la máxima fecha de creación de pedido, para evitar duplicados porque a veces la operación
# mete un SKU más al pedido un día después, y entonces tienes 2 filas con distinta fecha_creacion_dt para el mismo pedido_id
window_fecha = Window.partitionBy(
    F.col("pedido_id"), F.col("material_principal_id"), F.col("posicion_id")
).orderBy(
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

window_fecha = Window.partitionBy(
    F.col("pedido_id"), F.col("material_principal_id"), F.col("posicion_id")
).orderBy(F.col("fecha_evaluacion_dt").desc())

maestro_pedidos_df = (
    maestro_pedidos_df.withColumn(
        "ultimo_registro_flag", F.row_number().over(window_fecha)
    )
    .filter(F.col("ultimo_registro_flag") == 1)
    .drop("ultimo_registro_flag")
)

# COMMAND ----------
maestro_pedidos_combos_df = maestro_pedidos_df.join(
    df_combos, on=["organizacion_de_ventas_id", "material_principal_id"], how="left"
).join(df_materiales, on=["material_principal_id"], how="left")


df_combos_unidades = maestro_pedidos_combos_df.groupBy(
    "pedido_id",
    "posicion_id",
    "material_principal_id",
).agg(F.sum("unidades_por_combo_val").alias("total_unidades_por_combo"))

maestro_pedidos_combos_df = maestro_pedidos_combos_df.join(
    df_combos_unidades,
    on=[
        "pedido_id",
        "posicion_id",
        "material_principal_id",
    ],
    how="left",
)

maestro_pedidos_combos_df = (
    maestro_pedidos_combos_df.withColumn(
        "material_principal_combo_flag",
        F.when(F.col("material_id").isNull(), F.lit(0)).otherwise(F.lit(1)),
    )
    .withColumn(
        "unidades_qty",
        F.when(
            F.col("material_principal_combo_flag") == 1,
            F.round(
                (
                    (F.col("unidades_qty") / F.col("total_unidades_por_combo"))
                    * F.col("unidades_por_combo_val")
                ),
                0,
            ),
        ).otherwise(F.col("unidades_qty")),
    )
    .withColumn(
        "cajas_facturadas_val",
        F.round(F.col("cajas_fisicas_val") * F.col("unidades_qty"), 2),
    )
    .withColumn(
        "cajas_fisicas_val",
        F.round(F.col("cajas_consolidadas_val") * F.col("unidades_qty"), 2),
    )    
    .withColumn("cajas_8oz_val", F.col("cajas_8oz_val") * F.col("unidades_qty"))
    .drop("material_principal_combo_flag", "cajas_consolidadas_val")
)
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

path_core_pedidos = resolve_full_table_path(maestro_pedidos_ampliado)
print(f"Writing {maestro_pedidos_ampliado} in {path_core_pedidos}")

if full_run:
    try:
        # Intenta leer la tabla por si no existe
        df_maestro_pedidos_historico = spark.table(maestro_pedidos_ampliado)
        display(
            spark.sql(
                f"ALTER TABLE {maestro_pedidos_ampliado} CLUSTER BY (organizacion_de_ventas_id, fecha_creacion_dt) "
            )
        )
    # read initial data with delta conector directly
    except AnalysisException:
        print(
            f"La tabla {maestro_pedidos_ampliado} no existe. No se modificarán las llaves de clustering"
        )
    write_to_datalake(
        maestro_pedidos_combos_df,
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
        full_table_name=maestro_pedidos_ampliado,
        full_table_path=path_core_pedidos,
    )
    # Optimizar tabla
    spark.sql(f"OPTIMIZE {maestro_pedidos_ampliado}")
else:
    df_maestro_pedidos_historico = DeltaTable.forName(spark, maestro_pedidos_ampliado)
    # hacemos un upsert a cada tabla por país
    df_maestro_pedidos_historico.alias("target").merge(
        maestro_pedidos_combos_df.alias("source"),
        f"""
        source.pedido_id = target.pedido_id
        AND source.organizacion_de_ventas_id = target.organizacion_de_ventas_id
        AND source.fecha_ejecucion_dt >= target.fecha_ejecucion_dt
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
