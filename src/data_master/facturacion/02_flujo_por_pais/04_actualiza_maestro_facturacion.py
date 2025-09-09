# Databricks notebook source
from datetime import datetime, timedelta

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pycoritas.utils.tz import days_to_subtract, get_current_date_str
from pyspark.sql.types import StringType
from pyspark.sql.utils import AnalysisException

from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()

# COMMAND ----------

# Seteamos toda la config de tablas a utilizar
country_cd = conf.country_cd

# Inputs
maestro_facturacion_explosionado_table = (
    conf.silver.tables.maestro_facturacion_explosionado
)  # output, ya tiene país en el conf

# Outputs
maestro_facturacion_latest_table = (
    conf.silver.tables.maestro_facturacion_latest
)  # output, ya tiene país en el conf

# COMMAND ----------

# Seteamos parametros

country_cd = conf.country_cd
days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"
fecha_legacy = "2025-03-15"

if conf.facturacion_min_date_str:
    min_date_str = conf.facturacion_min_date_str  # fecha enviada en el parametro
elif days_range:
    min_date_str = days_to_subtract(days_range).strftime(date_format)  # ayer
else:
    min_date_str = get_current_date_str()  # hoy, si no hay parametro de days_range

if conf.facturacion_full_run:
    full_run = True
    min_date_str = "2000-01-01"
else:
    full_run = False


# Esta fecha se utiliza para buscar 2 semanas hacia atrás por default, así no tenemos que leer todo el dataframe.
# Se usan 2 semanas porque es un tiempo razonable en que se puede modificar una orden/factura.
min_date = datetime.strptime(min_date_str, date_format)
lookback_date = (min_date - timedelta(days=14)).strftime(date_format)

print(min_date_str)
print(lookback_date)


# COMMAND ----------

# Leemos las tablas que vamos a procesar y filtramos, según si es un run incremental o full_run
# Las que no están dentro del if, no se pueden filtrar por fecha
df_facturacion_latest = latest_by_str(
    spark.table(maestro_facturacion_explosionado_table).distinct(),
    col="fecha_ejecucion_dt",
    drop_col=False,
)

# COMMAND ----------

# Antes de hacer la actualización de rechazos, primero necesitamos que nuestro DataFrame tenga el schema igual al que se guarda la tabla

df_facturacion_latest = df_facturacion_latest.select(
    F.col("pais_cd").cast("string"),
    F.col("sociedad_de_ventas_id").cast("string"),
    F.col("organizacion_de_ventas_id").cast("string"),
    F.col("factura_id").cast("long"),
    F.col("posicion_sap_val").cast("long").alias("posicion_en_factura_val"),
    F.col("fecha_pedido_dt"),
    F.col("fecha_factura_dt"),
    F.col("fecha_creacion_factura_dt"),
    F.col("cliente_id").cast("string"),
    F.col("material_principal_id").cast("string"),
    F.col("material_principal_combo_flag").cast("integer"),
    F.col("documento_ventas_id").cast("string"),
    F.col("material_id").cast("string"),
    F.col("material_txt").cast("string"),
    F.col("sector_cd").cast("string"),
    F.col("planta_cd").cast("string"),
    F.col("supervisor_ventas_id").cast("string"),
    F.col("oficina_de_ventas_id").cast("string"),
    F.col("divisa_comercial_cd").cast("string").alias("divisa_cd"),
    F.col("canal_cd").cast("string"),
    F.col("subcanal_cd").cast("string"),
    F.col("etiqueta_cd").cast("string"),
    F.col("factura_cd").cast("string"),
    F.col("tipo_documento_de_venta_cd").cast("string"),
    F.col("divisa_comercial_cd").cast("string").alias("divisa_sociedad_cd"),
    F.col("divisa_comercial_cd").cast("string"),
    F.col("tasa_cambio_usd_val").cast("double"),
    F.col("unidad_medida_venta_cd").cast("string"),
    F.col("condicion_pago_cd").cast("string"),
    F.lit(None).cast(StringType()).alias("metodo_pago_cd"),  # krezco (deprecado)
    F.col("tipo_posicion_documento_comercial_cd").cast("string"),
    F.col("motivo_pedido_cd").cast("string"),  # esto luego se convierte a integer
    F.col("canal_de_distribucion_cd").cast("string"),
    F.col("ruta_id").cast("string"),
    F.col("fuente_cd").cast("string"),
    F.col("fecha_modificacion_dt"),
    F.to_date(F.col("fecha_ejecucion_dt"), "yyyy-MM-dd").alias("fecha_proceso_dt"),
    F.to_date(F.col("fecha_ejecucion_dt"), "yyyy-MM-dd").alias(
        "fecha_proceso_databricks_dt"
    ),
    F.col("generacion_pedido_dt").alias("pedido_generation_dt"),
    F.col("hora_creacion_local_ts"),
    F.col("documento_entrega_original_id").cast("string"),  # se usa para rechazos
    F.col("documento_de_ventas_anterior_id").cast("string"),  # se usa para rechazos
    F.col("documento_de_ventas_anterior_id")
    .alias("documento_referencia_anulacion_id")
    .cast("string"),
    F.col("documento_entrega_original_id")
    .alias("documento_asignacion_id")
    .cast("string"),
    F.col("semana_cd").alias("dia_semana_cd").cast("integer"),
    F.col("mes_cd").cast("integer"),
    F.col("anio_cd").cast("integer"),
    F.col("unidades_qty").cast("integer"),
    F.col("cajas_fisicas_val").cast("double"),
    F.col("cajas_facturadas_val").cast("double"),
    F.col("cajas_8oz_val").cast("double"),
    F.col("cajas_12oz_val").cast("double"),
    F.col("cajas_caribe_val").cast("double"),
    F.col("ingreso_referencia_pais_sin_impuesto_val").cast("double"),
    F.col("ingreso_referencia_pais_con_impuesto_val").cast("double"),
    F.col("descuento_canal_sin_impuesto_val").cast("double"),
    F.col("descuento_canal_con_impuesto_val").cast("double"),
    F.col("ingreso_oficina_sin_impuesto_val").cast("double"),
    F.col("ingreso_oficina_con_impuesto_val").cast("double"),
    F.col("descuento_grupo_precios_sin_impuesto_val").cast("double"),
    F.col("descuento_grupo_precios_con_impuesto_val").cast("double"),
    F.col("ingreso_cliente_sin_impuesto_val").cast("double"),
    F.col("ingreso_cliente_con_impuesto_val").cast("double"),
    F.col("descuento_factura_sin_impuesto_val").cast("double"),
    F.col("descuento_factura_con_impuesto_val").cast("double"),
    F.col("ingreso_real_facturado_sin_impuesto_val").cast("double"),
    F.col("ingreso_real_facturado_con_impuesto_val").cast("double"),
    F.col("notas_credito_debito_val").cast("double"),
    F.col("impuesto_selectivo_consumo_val").cast("double"),
    F.col("impuesto_municipal_val").cast("double"),
    F.col("facturacion_neta_sin_impuesto_val").cast("double"),
    F.col("facturacion_neta_con_impuesto_val").cast("double"),
    F.col("facturacion_neta_sin_impuesto_usd_val").cast("double"),
    F.col("dia_de_semana_visita_planeada_val").cast("integer"),
    F.col("distancia_val").cast("double"),
    F.col("visita_presencial_flag").cast("integer"),
    F.col("hora_inicio_visita_ts"),
    F.col("hora_fin_visita_ts"),
    F.col("fecha_visita_programada_dt").cast("date"),
    F.col("diferencia_dias_pedido_visita_val").cast("integer"),
    F.col("dia_de_semana_pedido_val").cast("integer"),
    F.col("dia_de_semana_visita_planeada_txt").cast("string"),
    F.col("dia_de_frecuencia_espejo_val").cast("long"),
    F.col("dia_de_frecuencia_espejo_txt").cast("string"),
    F.col("pedido_en_frecuencia_espejo_flag").cast("integer"),
    F.col("pedido_en_frecuencia_regular_flag").cast("integer"),
    F.col("distancia_visita_mas_reciente_metros_val").cast("double"),
    F.col("diferencia_visita_mas_reciente_minutos_val").cast("double"),
    F.col("hora_inicio_visita_comparacion_ts"),
    F.col("hora_fin_visita_comparacion_ts"),
    F.col("clasificacion_saludable_villano_txt").cast("string"),
    F.col("diferencia_inicio_visita_val").cast("double"),
    F.col("diferencia_fin_visita_val").cast("double"),
    F.col("pedido_en_tiempo_de_visita_flag").cast("integer"),
    F.col("pedido_en_horario_nocturno_flag").cast("integer"),
    F.col("clasificacion_pedido_txt").cast("string"),
    F.col("subclasificacion_pedido_txt").cast("string"),
)


# COMMAND ----------

# Si es una corrida incremental, leemos la tabla de facturación para poder actualizar rechazos de fechas anteriores
# Si no se ha inicializado la tabla primero, esto va a fallar
if not full_run:
    df_facturas_anteriores = (
        spark.read.table(maestro_facturacion_latest_table)
        .filter((F.col("fecha_creacion_factura_dt") >= lookback_date))
        .drop("rechazado_cd")
    )

# De aquí en adelante comienza toda la lógica de rechazos
lista_doc_rechazos = [
    "ZNEN",  # CBC
    "ZCEN",  # CBL (jamaica)
]

# Para identificar los rechazos se toman los tipos de documento "ZCEN" para jamaica y "ZNEN" para el resto de operaciones estos son los documentos de anulacion o rechazo estos se les debe colocar el flag1 en la tabla de facturacion.
# Luego de los documentos ZNEN y ZCEN se toma el campo ZUONR que es -> Asignación y se busca en la columna XBLNR (Referencia) para identificar a que Zpre,ztec,zver hacia referencia la anulacion.

df_rechazos = df_facturacion_latest.filter(
    F.col("factura_cd").isin(*lista_doc_rechazos)
).select("documento_entrega_original_id", "material_principal_id", "material_id")

df_rechazos = df_rechazos.dropDuplicates(
    ["documento_entrega_original_id", "material_principal_id", "material_id"]
)

df_rechazos = (
    df_rechazos.withColumnRenamed("documento_entrega_original_id", "referencia_id")
    .withColumnRenamed("material_principal_id", "material_principal_asignacion_id")
    .withColumnRenamed("material_id", "material_explosionado_asignacion_id")
)

df_rechazos = df_rechazos.select("*", (F.lit(2).alias("rechazado_cd")))

# Ahora uno el dataframe de rechazos con el dataframe de facturación
# Pero antes, voy a guardar un snapshot de la tabla de facturas si es un run incremental
if not full_run:
    df_facturas_antijoin = df_facturacion_latest

cond = [
    df_facturacion_latest.documento_de_ventas_anterior_id == df_rechazos.referencia_id,
    df_facturacion_latest.material_principal_id
    == df_rechazos.material_principal_asignacion_id,
    df_facturacion_latest.material_id
    == df_rechazos.material_explosionado_asignacion_id,
]

df_facturacion_latest = df_facturacion_latest.join(df_rechazos, how="left", on=cond)

# se agrega el flag a los propios documentos de rechazo ZNEN/ZCEN, y los que no, se quedan sin rechazo
df_facturacion_latest = df_facturacion_latest.withColumn(
    "rechazado_cd",
    F.when(F.col("factura_cd").isin(*lista_doc_rechazos), F.lit(1)).otherwise(
        F.col("rechazado_cd")
    ),
).withColumn(
    "rechazado_cd",
    F.when(F.col("rechazado_cd").isNull(), F.lit(0)).otherwise(F.col("rechazado_cd")),
)

# elimino las columnas que usé
df_facturacion_latest = df_facturacion_latest.drop(
    "referencia_id",
    "material_principal_asignacion_id",
    "material_explosionado_asignacion_id",
)

# COMMAND ----------

# Ahora vamos a buscar los rechazos que quedan en el histórico, cuando es un run incremental
# Cuando es full_run no hacemos esto porque el paso anterior actualiza todas las facturas en un full_run

if not full_run:
    cond = [
        df_facturas_antijoin.documento_de_ventas_anterior_id
        == df_rechazos.referencia_id,
        df_facturas_antijoin.material_principal_id
        == df_rechazos.material_principal_asignacion_id,
        df_facturas_antijoin.material_id
        == df_rechazos.material_explosionado_asignacion_id,
    ]

    df_rechazos_historico = df_rechazos.join(
        df_facturas_antijoin.filter(~(F.col("factura_cd").isin(*lista_doc_rechazos))),
        how="left_anti",
        on=cond,
    )

    df_rechazos_historico = df_rechazos_historico.select(
        "referencia_id",
        "material_principal_asignacion_id",
        "material_explosionado_asignacion_id",
        "rechazado_cd",
    ).distinct()

    a = df_rechazos_historico.count()
    print(f"se encontraron {a} registros que deben buscarse en la tabla historica")

    # se mapean que registros de la factura han sufrido rechazos, se realiza a nivel de material.
    cond_history = [
        df_facturas_anteriores.documento_de_ventas_anterior_id
        == df_rechazos_historico.referencia_id,
        df_facturas_anteriores.material_principal_id
        == df_rechazos_historico.material_principal_asignacion_id,
        df_facturas_anteriores.material_id
        == df_rechazos_historico.material_explosionado_asignacion_id,
    ]

    # se realiza un innerjoin para quedarse unicamente con las facturas que encuentre alguna coincidencia en almenos 1 material
    df_fact_validacion_rechazo = df_facturas_anteriores.join(
        df_rechazos_historico, how="inner", on=cond_history
    )

    # se agrega el flag a los propios documentos de rechazo ZNEN/ZCEN, y los que no, se quedan sin rechazo
    df_fact_validacion_rechazo = df_fact_validacion_rechazo.withColumn(
        "rechazado_cd",
        F.when(F.col("factura_cd").isin(*lista_doc_rechazos), F.lit(1)).otherwise(
            F.col("rechazado_cd")
        ),
    ).withColumn(
        "rechazado_cd",
        F.when(F.col("rechazado_cd").isNull(), F.lit(0)).otherwise(F.col("rechazado_cd")),
    )

    # actualizo la fecha de procesamiento de esas facturas
    df_fact_validacion_rechazo = df_fact_validacion_rechazo.withColumn(
        "fecha_proceso_databricks_dt",
        F.to_date(F.lit(get_current_date_str()), "yyyy-MM-dd"),
    )

    df_fact_validacion_rechazo = df_fact_validacion_rechazo.drop(
        "referencia_id",
        "material_principal_asignacion_id",
        "material_explosionado_asignacion_id",
    )
    # Dejamos estos displays para monitorear los casos de rechazos no encontrados
    print(df_fact_validacion_rechazo.count())
    display(df_fact_validacion_rechazo)


# COMMAND ----------

# Ahora tenemos que abordar la casuística en que:
# 1. Estamos actualizando una factura rechazada en el histórico
# 2. Pero también llegó una modificación a esta factura para el procesamiento del día
# Si no se hace nada, se va a duplicar al momento de unir los dataframes

if not full_run:
    list_facturas_historico = df_fact_validacion_rechazo.select("factura_id").distinct()

    facturas_descartar_historico = (
        df_facturacion_latest.join(
            list_facturas_historico, on="factura_id", how="inner"
        )
        .select("factura_id")
        .distinct()
    )  # se valida aquellas que estan duplicadas con lo que se procesó hoy

    df_fact_validacion_rechazo = df_fact_validacion_rechazo.join(
        facturas_descartar_historico, how="left_anti", on="factura_id"
    )
    # se une el dataframe de las facturas procesadas hoy + las facturas que tienen un rechazo en el histórico
    df_facturacion_latest = df_facturacion_latest.unionByName(
        df_fact_validacion_rechazo
    )


# COMMAND ----------

# Ahora guardamos todo y nos vamos a casa
table_name = maestro_facturacion_latest_table
path_core_historico = resolve_full_table_path(table_name)
print(f"Writing {table_name} in {path_core_historico}")
if full_run:
    try:
        # Intenta leer la tabla por si no existe
        df_facturacion_historico = spark.table(table_name)
        display(
            spark.sql(
                f"ALTER TABLE {table_name} CLUSTER BY (organizacion_de_ventas_id, fecha_factura_dt) "
            )
        )
    # read initial data with delta conector directly
    except AnalysisException:
        print(
            f"La tabla {table_name} no existe. No se modificarán las llaves de clustering"
        )
    write_to_datalake(
        df_facturacion_latest,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
            .clusterBy("organizacion_de_ventas_id", "fecha_factura_dt")
        ),
        full_table_name=table_name,
        full_table_path=path_core_historico,
    )

    # Optimizar tabla
    spark.sql(f"OPTIMIZE {table_name}")
else:
    df_facturacion_historico = DeltaTable.forName(spark, table_name)
    # hacemos un merge into para actualizar las antiguas (que fueron modificadas) e insertar las nuevas
    df_facturacion_historico.alias("target").merge(
        df_facturacion_latest.alias("source"),
        f"""
        source.factura_id = target.factura_id 
        AND source.sociedad_de_ventas_id = target.sociedad_de_ventas_id 
        AND source.organizacion_de_ventas_id = target.organizacion_de_ventas_id 
        AND source.oficina_de_ventas_id = target.oficina_de_ventas_id 
        AND source.cliente_id = target.cliente_id 
        AND source.material_principal_id = target.material_principal_id 
        AND source.material_id = target.material_id 
        AND source.posicion_en_factura_val = target.posicion_en_factura_val 
        AND source.fecha_creacion_factura_dt = target.fecha_creacion_factura_dt 
        AND source.fuente_cd = target.fuente_cd 
        AND source.fecha_proceso_databricks_dt >= target.fecha_proceso_databricks_dt
        """,
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# Validacion para verificar si existian duplicados durante las pruebas
# Eliminar esto para pasar a prod
# df_pedido = spark.read.table(table_name)
# df_pedido = df_pedido.groupby(
#     "sociedad_de_ventas_id",
#     "factura_id",
#     "oficina_de_ventas_id",
#     "material_principal_id",
#     "posicion_en_factura_val",
#     "material_id",
#     "motivo_pedido_cd",
# ).agg(F.count(F.col("factura_id")).alias("conteo"))
# df_pedido = df_pedido.filter(F.col("conteo") >= 2)
# rows = df_pedido.count()
# print(f"table {table_name} has {rows} duplicated rows")
