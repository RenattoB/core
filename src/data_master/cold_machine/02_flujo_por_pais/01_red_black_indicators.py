# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F

from pyspark.sql.functions import coalesce
from functools import reduce
from datetime import datetime as dt
from dateutil.relativedelta import relativedelta
from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import (
    transform_maestro_cliente
)

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_multi_region_obj_name, resolve_full_table_path
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

country_cd = conf.country_cd
#obtengo la configuracion solo por el pais
list_sales_org = (conf.country_cold_machine.get(country_cd)).get("sales_org", [])
list_category = conf.lists.category
criterios = conf.lists.criterios

# tablas de entrada
SILVER_TABLE_MASTER_INVOICES = conf.silver.tables.maestro_facturacion_latest
MASTER_CLIENT = conf.silver.tables.maestro_clientes
MASTER_MATERIAL = conf.silver.tables.maestro_materiales
COLD_MACHINE_BASE = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_base)
CRITERIONS_BASE = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_criterios)

# tabla de salida
silver_indicadores_rn = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn)
silver_venta_cajas_rn = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_venta_cajas_rn)

# tabla de salida unicamente para cierre de mes
silver_indicadores_rn_cierre = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_indicadores_rn_cierre)
silver_venta_cajas_rn_cierre = resolve_multi_region_obj_name(conf.silver.tables.equipo_frio_venta_cajas_rn_cierre)

# ----------------------
# Rango de fechas para filtrado de maestro_facturacion
# ----------------------

# Obtener fecha base (desde config o actual)
fecha_ejecucion_dt = dt.strptime(get_current_date_str(), "%Y-%m-%d")
cierre_mes = fecha_ejecucion_dt.day <= 5

# Calcular fechas de inicio y fin
min_fact_date = fecha_ejecucion_dt.replace(day=1) - relativedelta(months=3)
max_fact_date = min_fact_date + relativedelta(months=4)

logger.info(f"Rangos de fecha maestro facturacion: {min_fact_date}, {max_fact_date}")
logger.info("oficinas a calcular: %s", list_sales_org)
logger.info("categorias a calcular: %s", list_category)
logger.info("criterios a calcular: %s", criterios)


# COMMAND ----------
# ======================
# maestro_facturacion
# ======================

maestro_facturacion_raw = spark.table(SILVER_TABLE_MASTER_INVOICES)

# filtros por rango de fechas del maestro de fac. lo convierto a lago re utilizable
# ya que lo necesito para cuando es cirre de mes que solo se usa en el calculo de ventas de cajas
def generar_facturacion_df(maestro_facturacion_raw, min_date, max_date):
    return maestro_facturacion_raw.filter(
        (F.col("fecha_factura_dt").between(min_date, max_date))
        & (F.col("pais_cd") == country_cd.upper())
        & (F.col("organizacion_de_ventas_id").isin(*list_sales_org))
    )
# COMMAND ----------
# ======================
# maestro_cliente
# ======================

maestro_cliente = spark.table(MASTER_CLIENT)

# filtros para maestro clientes

maestro_cliente = transform_maestro_cliente(
    maestro_cliente
    .filter(
        (F.col("organizacion_de_ventas_id").isin(*list_sales_org))
    )
)

# COMMAND ----------
# ======================
# maestro_materiales
# ======================

maestro_materiales = spark.table(MASTER_MATERIAL)

# filtros para maestro clientes

maestro_materiales = (
    maestro_materiales
    .filter(
        (F.col("material_tipo_txt") == "Producto Terminado")
        & (F.col("material_comercial_txt").isNotNull()) 
        & (F.col("material_categoria_txt").isin(*list_category))
    )
)

# COMMAND ----------
# ======================
# geneara venta de cajas fisicas. 
# ======================
# esto de igual forma es una fucnion ya que lo necesito para cuando es 
# calculo diario a si como para generar el dataframe de cierre de mes para los primeros 5 dias.
def generar_ventas_cajas_df(fact_df, materiales_df, equipo_df, anho_mes_values, fecha_ejecucion):
    df = (
        fact_df
        .join(materiales_df, on="material_id", how="inner")
        .withColumnRenamed("cliente_id", "cliente_original_id")
        .withColumn("anho_mes", F.date_format("fecha_factura_dt", "yyyy-MM"))
        .filter(F.col("anho_mes").isin(anho_mes_values))
        .groupBy("cliente_original_id", "anho_mes")
        .agg(
            F.sum(F.col("material_caja_fisica_val") * F.col("unidades_qty")).alias("ventas_cjs_fisicas"),
            F.sum(
                F.when(
                    F.upper(F.col("material_categoria_txt")).like("%CERVEZA%"),
                    F.col("material_caja_fisica_val") * F.col("unidades_qty")
                ).otherwise(0)
            ).alias("ventas_cerveza_cjs_fisicas")
        )
    )

    # Renombrar columna anho_mes según el offset
    anho_mes_column_map = {
        anho_mes: f"cajas_mes_offset_minus_{idx}_val"
        for idx, anho_mes in enumerate(anho_mes_values)
    }
    df = df.replace(anho_mes_column_map, subset=["anho_mes"])

    # Enriquecer con cliente_id y equipo_cat
    df = df.join(
        equipo_df.select("cliente_id", "cliente_original_id", "equipo_cat").dropDuplicates(),
        on="cliente_original_id",
        how="inner"
    )

    # Pivotear por anho_mes
    df = (
        df
        .groupBy("cliente_id", "equipo_cat")
        .pivot("anho_mes")
        .agg(
            F.sum(
                F.when(F.col("equipo_cat") == "PEPSI", F.col("ventas_cjs_fisicas"))
                .otherwise(F.col("ventas_cerveza_cjs_fisicas"))
            ).alias("ventas")
        )
    ).withColumn("fecha_ejecucion_dt", F.lit(fecha_ejecucion))

    return df

# COMMAND ----------
# empezamos con las transformaciones 

equipos_frios_attr = spark.table(COLD_MACHINE_BASE)

equipos_frios_attr = (
    equipos_frios_attr
    .filter(
        (F.col("fecha_ejecucion_dt") == fecha_ejecucion_dt)
    )
    .withColumnRenamed("cliente_id", "kunnr")
    .withColumn("equipo_cd",F.col("equipo_cd").cast("string"))
)

# COMMAND ----------
# limpio mi tabla de criterios, y creo un diccionario de criterios, benditos criterios son un monton. ehhh...
df_criterios = spark.table(CRITERIONS_BASE)

# Iteramos por cada criterio
criterios = {k: None for k in criterios}

for k in criterios:
    logger.info(f"Procesando criterio: {k}")
    
    # Filtramos por criterio
    criterio_df = df_criterios.filter(F.col("criterio") == k)
    
    # Pivot para volver a su forma original: una fila por 'fila' (grupo), columnas = campo
    if criterio_df.count() > 0:
        pivot_df = (
            criterio_df
            .groupBy("id_fila")  # grupo por fila numérica
            .pivot("id_columna")   # columnas serán los valores de "campo"
            .agg(F.first("valor"))  # tomamos el primer valor de cada campo por fila
        ).drop(F.col("id_fila"))

        # Verificamos si tiene una sola fila y todos los valores son "x"
        if pivot_df.count() == 1 and reduce(
            lambda x, y: x and str(pivot_df.select(y).collect()[0][0]).lower() == "x",
            pivot_df.columns,
            True
        ):
            logger.info(f"❌ Eliminando criterio inválido: {k}")
            criterios[k] = pivot_df.limit(0)  # DataFrame vacío
        else:
            criterios[k] = pivot_df
            logger.info(f"✅ Criterio cargado: {k} con {pivot_df.count()} filas\n")
    else:
        logger.info(f"⚠️ No se encontraron datos para criterio: {k}")
        criterios[k] = spark.createDataFrame([], schema="")

# COMMAND ----------
# enriquecer el equipo frio base, agrego el diccionario de tablas para poder utilizarlo, ehh. 

equipo_frio_base_general_df = (
    equipos_frios_attr

    # se hace un join contra el maestro cliente para excluir equipos sin codigo de cliente asignado
    .join( 
        maestro_cliente,
        on= F.lpad(F.col("kunnr"), 10, "0") == F.lpad(F.col("cliente_id"), 10, "0"), 
        how="right"
    )
    .drop("cliente_id")

    # JOIN con codigo_centralizado
    .join(
        criterios["codigo_centralizado"].select(
            F.col("codigo"),
            F.col("codcentralizado")
        ),
        on=F.lpad(F.col("kunnr"), 10, "0") == F.lpad(F.col("codigo"), 10, "0"),
        how="left"
    )
    .withColumn("kunnr_original", F.col("kunnr"))
    .withColumn(
        "kunnr",
        F.when(F.col("codcentralizado").isNull(), F.col("kunnr"))
        .otherwise(F.lpad(F.col("codcentralizado"), 10, "0"))
    ) # reemplazo de kunnr por codigo centralizado
    .drop("codigo", "codcentralizado")

    # LEFT ANTI JOINS para exclusiones
    .join(
        criterios["exclusion_modelo"].withColumnRenamed("modelo", "exclusion_modelo"),
        on= F.lpad(F.col("material_id"), 18, "0") == F.lpad(F.col("exclusion_modelo"), 18, "0"),
        how="left_anti" # se eliminan los modelos que no sean coolers, esto a traves del campo matnr
    )
    .join(
        criterios["exclusion_cliente"],
        on= F.lpad(F.col("kunnr"), 10, "0") == F.lpad(F.col("codigo"), 10, "0"),
        how="left_anti" # se eliminan los clientes que no desean visualizar en el reporte, cada pais tiene su propia lista
    )
    .join(
        criterios["exclusion_serie"],
        on= F.lpad(F.col("serie_id"), 18, "0") == F.lpad(F.col("serie"), 18, "0"),
        how="left_anti" # eliminar equipos segun su serie (aplica en gt para descargos) en otros paises se excluye por razones distintas.
    )
    .join(
        criterios["exclusion_activo"],
        on= F.lpad(F.col("activo_fijo_id"), 18, "0") == F.lpad(F.col("activo"), 18, "0"),
        how="left_anti" # eliminar equipos por numero de Activos
    )
    .join(
        criterios["exclusion_oficina"],
        on= F.col("oficina_de_ventas_id") == F.col("oficina"),
        how="left_anti" # eliminar oficinas_de_ventas que no deseen visualizar
    )
    .join(
        criterios["exclusion_ruta"],
        on= F.col("ruta_id") == F.col("ruta"),
        how="left_anti" # eliminar rutas de venta--- si se requiere
    )
    .join(
        criterios["exclusion_terminacion_ruta"],
        on= F.col("ruta_tipo_cd") == F.col("terminacion"),
        how="left_anti" # eliminar ruta por su terminacion (ultimso 3 digitos) si se requiere
    )
    .join(
        criterios["exclusion_etiqueta"],
        on= F.col("etiqueta_cd") == F.col("etiqueta"),
        how="left_anti" # eliminar algun tipo de etiquetado si se requiere
    )

    # Reactivaciones LEFT JOIN
    .join(
        criterios["reactivado_serie"].select(
            F.col("serie"),
            F.col("status").alias("nuevo_reactivado_status_serie")
        ),
        on= F.lpad(F.col("serie_id"), 18, "0") == F.lpad(F.col("serie"), 18, "0"),
        how="left"
    )
    .drop("serie") # se obtiene el status nuevo/reactivado por serie, algunos paises como guatemala lo hacen de esta manera
    .join(
        criterios["reactivado_modelo"].select(
            F.col("modelo").alias("reactivado_modelo"),
            F.col("anho"),
            F.col("status").alias("nuevo_reactivado_status_modelo")
        ),
        on=[
            F.lpad(F.col("modelo_id"), 18, "0") == F.lpad(F.col("reactivado_modelo"), 18, "0"),
            F.lpad(F.col("anho_de_fabricacion"), 18, "0") == F.lpad(F.col("anho"), 18, "0")
        ],
        how="left"
    )
    .drop("modelo", "anho") # se obtiene el status nuevo/reactivado por modelo, algunos paises como ecuador lo hacen de esta manera
    .join(
        criterios["reactivado_activo"].select(
            F.col("activo"),
            F.col("status").alias("nuevo_reactivado_status_activo")
        ),
        on= F.lpad(F.col("activo_fijo_id"), 18, "0") == F.lpad(F.col("activo"), 18, "0"),
        how="left"
    )
    .drop("activo") # Se obtiene el status nuevo/reactivado por activo Activo fijo,

    # JOIN con metas físicas (solo CLASE = GENERAL)
    .join(
        criterios["metas_cajas_fisicas"]
        .filter(F.col("clase") == "GENERAL"), # filtra metasgenerales si org tiene metas distintas para otra clase cliente/eqipo se hace dsps
        on= F.lpad(F.col("material_id"), 18, "0") == F.lpad(F.col("Material"), 18, "0"),
        how="left"
    )
    .drop("Material")

    # Eliminar duplicados por serie_id
    .dropDuplicates(["serie_id"]) # eliminar duplicados
)

# COMMAND ----------
# Se coloca en la columna "nuevo_reactivado_status" el status final, 
# se tenian 3 columnas para cada status se consolida todo en 1,
# en caso de que el pais maneje cualquiera de estas 3 formas de segmentar.
equipo_frio_base_general_df = equipo_frio_base_general_df.withColumn(
    "status_activo_cd",
    coalesce(
        F.col("nuevo_reactivado_status_serie"),
        F.col("nuevo_reactivado_status_modelo"),
        F.col("nuevo_reactivado_status_activo"),
    )
).drop(
    "nuevo_reactivado_status_serie",
    "nuevo_reactivado_status_modelo",
    "nuevo_reactivado_status_activo"
)

# COMMAND ----------
# renombraremos las columnas, respetando el naming convention.

column_rename_map = {
    "kunnr": "cliente_id",
    "kunnr_original": "cliente_original_id",
    "serie_id": "serie_id",
    "material_id": "material_id",
    "activo_fijo_id": "activo_fijo_id",
    "anho_de_fabricacion": "anho_de_fabricacion",
    "verde": "meta_verde_val",
    "amarillo_maximo": "meta_amarillo_max_val",
    "amarillo_minimo": "meta_amarillo_min_val",
    "rojo_maximo": "meta_rojo_max_val",
    "rojo_minimo": "meta_rojo_min_val",
    "negro": "meta_negro_val",
    "equipo_id": "equipo_id",
    "equipo_cd": "equipo_typ",
    "sociedad_de_ventas_id": "sociedad_de_ventas_equipo_id",
    "etiqueta_de_activo": "activo_flag",
    "imagen_cd": "imagen_cd",
    "marca_cd": "marca_cd",
    "modelo_id": "modelo_id",
    "situacion_cd": "situacion_cd",
    "situacion_en_bodega_cd": "situacion_en_bodega_cd",
    "contrato_status_cd": "contrato_status_cd",
    "nuevo_reactivado_status": "nuevo_reactivado_status_cd",
    "categoria_final": "equipo_tamanho_cat",
    "tipo": "equipo_cat",
    "clase_equipo_cd": "equipo_micro_cat",
    "clase": "tipo_meta_cd",
}

# columnas a eliminar si existen
columns_to_drop = [
    "invnr", "iloan", "lbbsa", "b_lager", "sobkz", "eqart",
    "tipo_de_plan_de_colocacion", "estado_cuarentena",
    "reactivado_modelo", ""
]

# renombrar columnas
for old_name, new_name in column_rename_map.items():
    if old_name in equipo_frio_base_general_df.columns:
        equipo_frio_base_general_df = equipo_frio_base_general_df.withColumnRenamed(old_name, new_name)

# eliminar columnas si existen
cols_existentes = [c for c in columns_to_drop if c in equipo_frio_base_general_df.columns]
equipo_frio_base_general_df = equipo_frio_base_general_df.drop(*cols_existentes)

# COMMAND ----------
# filtro por equipos tipo PEPSI o CERVEZA
equipo_frio_base_general_df = equipo_frio_base_general_df.filter(
    F.col("equipo_cat").isin(["CERVEZA", "PEPSI"])
)

cant_equipos = equipo_frio_base_general_df.count()

logger.info(f"✅ Se han obtenido {cant_equipos} equipos fríos tipo CERVEZA o PEPSI.")

# COMMAND ----------
# Obtener la fecha de ejecución y el primer día del mes

today = fecha_ejecucion_dt
first_day_current_month = today.replace(day=1)

logger.info(f"📅 Fecha de ejecución: {today}")
logger.info(f"📌 Usando {first_day_current_month} como primer día del mes")

# Reemplazar valores nulos en fecha de instalación
equipo_frio_base_general_df = equipo_frio_base_general_df.withColumn(
    "fecha_instalacion_cooler_dt",
    F.when(
        F.col("fecha_inicio_asignacion_dt").isNull(),
        F.lit("1999-01-01")
    ).otherwise(F.col("fecha_inicio_asignacion_dt"))
)

# Separar equipos instalados durante el mes en curso
equipos_instalados_en_mes = equipo_frio_base_general_df.filter(
    F.col("fecha_instalacion_cooler_dt") >= F.lit(first_day_current_month)
)

# Filtrar el DataFrame principal quitando los instalados en el mes
equipo_frio_base_general_df = equipo_frio_base_general_df.filter(
    F.col("fecha_instalacion_cooler_dt") < F.lit(first_day_current_month)
).drop("fecha_instalacion_cooler_dt")

# Métricas para trazabilidad
no_equipos_final = equipo_frio_base_general_df.count()
equipos_descartados = cant_equipos - no_equipos_final

logger.info(f"✅ Equipos fríos finales: {no_equipos_final}")
logger.info(f"🚫 Equipos descartados por instalación en mes actual: {equipos_descartados}")

# COMMAND ----------
# agregacion de criterios de base_oficinas_metas
expected_cols = {
    "material": "material_id",
    "verde": "meta_verde_val",
    "amarillo_maximo": "meta_amarillo_max_val",
    "amarillo_minimo": "meta_amarillo_min_val",
    "rojo_maximo": "meta_rojo_max_val",
    "rojo_minimo": "meta_rojo_min_val",
    "negro": "meta_negro_val",
    "clase": "tipo_meta_cd",
    "tipo": "equipo_cat",
    "clase_de_equipo": "equipo_micro_cat",  # ← esta puede faltar
}

# Extraer las oficinas consideradas "moderno"
oficinas_moderno = criterios["base_oficinas_metas"]

# Filtrar las metas solo para clase MODERNOCVZ (ya viene cargado todo el dataset)
df_metas = criterios["metas_cajas_fisicas"].filter(F.col("CLASE") == "MODERNOCVZ")

# renombre las columnas segun lo que tengo mapeado en el diccionario
select_exprs = [
    F.col(old).alias(new)
    for old, new in expected_cols.items()
    if old in df_metas.columns
]

df_switch_metas = df_metas.select(*select_exprs)

# COMMAND ----------
# Filtrar equipos de cerveza ubicados en oficinas modernas
df_equipo_frio_meta_cambiada = (
    equipo_frio_base_general_df
    .filter(F.col("equipo_cat") == "CERVEZA")
    .join(
        oficinas_moderno,
        on=F.col("oficina_de_ventas_id") == F.col("oficina"),
        how="inner"
    )
    .drop(
        "meta_verde_val",
        "meta_amarillo_max_val",
        "meta_amarillo_min_val",
        "meta_rojo_max_val",
        "meta_rojo_min_val",
        "meta_negro_val",
        "tipo_meta_cd",
        "equipo_cat",
        "oficina",
        "tipo_oficina"
    )
    .join(
        df_switch_metas,
        on=["material_id"],
        how="inner"
    )    
)

# COMMAND ----------
# Excluir estos equipos del dataset original usando semi join invertido (anti join)
df_equipo_frio_meta_fija = equipo_frio_base_general_df.join(
    df_equipo_frio_meta_cambiada.select("serie_id").dropDuplicates(),
    on="serie_id",
    how="left_anti"
)

# Combinar ambos dataframes
equipo_frio_base_post = df_equipo_frio_meta_fija.unionByName(df_equipo_frio_meta_cambiada)

# Filtrar nuevamente por equipos válidos (refuerzo por limpieza)
equipo_frio_base_post = (
    equipo_frio_base_post
    .filter(
        F.col("equipo_cat").isin(["PEPSI", "CERVEZA"])
    )
)

print("✅ Se aplicaron metas MODERNOCVZ correctamente y se reconstruyó el dataset final.")

# COMMAND ----------
# vamos a guardar la informacion en el indicador_rn_{country}
path_core_cold_machine = resolve_full_table_path(silver_indicadores_rn)
print(f"Writing {silver_indicadores_rn} in {path_core_cold_machine}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("fecha_ejecucion_dt")
)

write_to_datalake(
    equipo_frio_base_post,
    writer_placeholder,
    full_table_name=silver_indicadores_rn,
    full_table_path=path_core_cold_machine,    
)

# COMMAND ----------
# vamos a guardar la informacion en el indicador_rn_cierre_mes_{country}
# esto solo se ejecuta los primeros 5 dias de inicio de cada mes
# siento que esta de mas pero lo guardo por eso de que la operatoria lo use
if cierre_mes:
    path_core_cold_machine = resolve_full_table_path(silver_indicadores_rn_cierre)
    print(f"Writing {silver_indicadores_rn_cierre} in {path_core_cold_machine}")
    # configuramos el guardado
    writer_placeholder = (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("fecha_ejecucion_dt")
    )

    write_to_datalake(
        equipo_frio_base_post,
        writer_placeholder,
        full_table_name=silver_indicadores_rn_cierre,
        full_table_path=path_core_cold_machine,    
    )

# COMMAND ----------
# vamos a agregar una tabla mas, para el calculo de ventas en cajas físicas (últimos 4 meses)
# Definir rango de meses a considerar
anho_mes_range = range(0, 4)

# Obtener lista de strings YYYY-MM de los últimos meses
anho_mes_values = [
    (fecha_ejecucion_dt - relativedelta(months=offset)).strftime("%Y-%m")
    for offset in anho_mes_range
]

logger.info(anho_mes_values)
# COMMAND ----------
# Crear DataFrame con ventas de cajas físicas
maestro_facturacion_df = generar_facturacion_df(maestro_facturacion_raw, min_fact_date, max_fact_date)

ventas_cjs_fisicas_df = generar_ventas_cajas_df(
    maestro_facturacion_df,
    maestro_materiales,
    equipo_frio_base_post,
    anho_mes_values,
    get_current_date_str()
)

# COMMAND ----------
# vamos a guardar la informacion en el indicador_rn_{country}

path_core_cold_machine = resolve_full_table_path(silver_venta_cajas_rn)
print(f"Writing {silver_venta_cajas_rn} in {path_core_cold_machine}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("fecha_ejecucion_dt")
)

write_to_datalake(
    ventas_cjs_fisicas_df,
    writer_placeholder,
    full_table_name=silver_venta_cajas_rn,
    full_table_path=path_core_cold_machine,    
)

# COMMAND ----------
# vamos a guardar la informacion en el indicador_rn_cierre_mes_{country}
# esto solo se ejecuta los primeros 5 dias de inicio de cada mes
if cierre_mes:
    # tabla de salida unicamente para cierre de mes

    min_fact_date_cierre = fecha_ejecucion_dt.replace(day=1) - relativedelta(months=4)
    max_fact_date_cierre = min_fact_date_cierre + relativedelta(months=4)
    # Definir rango de meses a considerar, esto para que me tome el 4
    anho_mes_range = range(1, 5)
    anho_mes_values_cierre = [
        (fecha_ejecucion_dt.replace(day=1) - relativedelta(months=offset)).strftime("%Y-%m")
        for offset in anho_mes_range
    ]

    logger.info(f"Rangos de fecha maestro facturacion: {min_fact_date_cierre}, {max_fact_date_cierre}")
    logger.info(f"Rangos de meses: {anho_mes_values_cierre}")

    maestro_facturacion_cierre_df = generar_facturacion_df(
        maestro_facturacion_raw, min_fact_date_cierre, max_fact_date_cierre
    )

    ventas_cjs_fisicas_cierre_df = generar_ventas_cajas_df(
        maestro_facturacion_cierre_df,
        maestro_materiales,
        equipo_frio_base_post,
        anho_mes_values_cierre,
        get_current_date_str()
    )

    path_core_cold_machine = resolve_full_table_path(silver_venta_cajas_rn_cierre)
    print(f"Writing {silver_venta_cajas_rn_cierre} in {path_core_cold_machine}")

    # configuramos el guardado
    writer_placeholder = (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("fecha_ejecucion_dt")
    )

    write_to_datalake(
        ventas_cjs_fisicas_cierre_df,
        writer_placeholder,
        full_table_name=silver_venta_cajas_rn_cierre,
        full_table_path=path_core_cold_machine,    
    )