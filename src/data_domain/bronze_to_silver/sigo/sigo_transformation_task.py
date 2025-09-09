# Databricks notebook source

# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
from datetime import datetime
from delta.tables import DeltaTable
from pyspark.sql.window import Window
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.utils.logging_config import get_logger
from src.utils.sap_c4c_utils import write_to_silver_table, parse_survey_xml
from src.project import task_init

# Inicialización
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()
endpoint_key = "No definido"
# COMMAND ----------

try:
    # --- Configuración y Parámetros ---
    # Este notebook recibe el endpoint a procesar y la partición de fecha de ingesta del job anterior.
    dbutils.widgets.text("endpoint_key", "", "Key of the endpoint to process from conf.yaml")
    dbutils.widgets.text("upstream_task_name", "", "The name of the upstream ingestion task to get values from")
    endpoint_key = dbutils.widgets.get("endpoint_key")
    upstream_task_name = dbutils.widgets.get("upstream_task_name")
    ingestion_date = dbutils.jobs.taskValues.get(taskKey=upstream_task_name, key="ingestion_date")

    if not endpoint_key or not ingestion_date:
        raise ValueError("Los parámetros 'endpoint_key' e 'ingestion_date' son requeridos.")

    sigo_conf = conf.api_sigo
    endpoint_conf = sigo_conf.endpoints[endpoint_key]
    bronze_table_name = sigo_conf.bronze_tables[endpoint_key]
    silver_table_name = endpoint_conf.target_table
    pk_column = endpoint_conf.pk

    logger.info("Iniciando TRANSFORMACIÓN (Bronce -> Silver) para el endpoint: '%s'", endpoint_key)
    logger.info("Leyendo partición 'fecha_ingesta=%s' de la tabla: %s", ingestion_date, bronze_table_name)

    # --- LECTURA DE CAPA BRONCE ---
    # Leemos únicamente la partición de la fecha de ingesta que nos pasó el job anterior
    df_raw = spark.read.table(bronze_table_name).where(F.col("fecha_ingesta") == ingestion_date)

    if df_raw.rdd.isEmpty():
        logger.warning("No se encontraron datos en la partición '%s' de la capa Bronce. Finalizando el task.",
                       ingestion_date)
        dbutils.notebook.exit(f"No hay datos para procesar para la fecha {ingestion_date}.")

    # --- TRANSFORMACIÓN (BRONCE -> SILVER) ---
    logger.info("Iniciando transformaciones para la capa Silver.")
    silver_columns_list = endpoint_conf.select.split(',')
    df_silver_selected = df_raw.select(*silver_columns_list)
    if "__metadata" in df_silver_selected.columns: df_silver_selected = df_silver_selected.drop("__metadata")

    # --- Transformación de Datos ---
    date_columns = [
        "EntityLastChangedOn", "CreationOn", "CreatedOn", "RequestFinisheddatetimeContent",
        "RequestCloseddatetimeContent", "RequestInitialReceiptdatetimecontent",
        "TextCreatedOn", "ClosingDate_KUT", "CreationDateTime", "ExecutionDate_KUT", "LastChangeDateTime"
    ]
    # Transformación de Fechas
    df_transformed = df_silver_selected
    for col_name in date_columns:
        if col_name in df_transformed.columns:
            # el api puede enviar tanto formato ISO como unixtimestamp entonces debemos hacer handling a ambas
            df_transformed = df_transformed.withColumn(
                col_name,
                F.when(
                    F.col(col_name).contains("/Date("),
                    # Handle /Date(timestamp)/
                    (F.regexp_extract(F.col(col_name), r"\((\d+)\)", 1).cast("long") / 1000).cast("timestamp")
                ).when(
                    F.col(col_name).rlike(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z"),
                    # Handle ISO 8601 
                    F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'")
                ).otherwise(
                    F.to_timestamp(F.col(col_name))  
                )
            )
    # Renombrado de Columnas
    renaming_map = sigo_conf.get('renaming_map', {}).get(endpoint_conf.path.strip('/'), {})
    df_final = df_transformed
    final_pk_column = pk_column
    if renaming_map:
        for old_name, new_name in renaming_map.items():
            if old_name in df_final.columns: df_final = df_final.withColumnRenamed(old_name, new_name)
        final_pk_column = renaming_map.get(pk_column, pk_column)
        logger.info("Nombres de columnas estandarizados.")

    # --- Post-procesamiento condicional para encuestas ---
    post_processing_func_name = endpoint_conf.get("post_processing_function")
    if post_processing_func_name == "parse_survey_xml":
        source_binary_col = renaming_map.get("RepresentationBinaryObject", "representation_binary_object")

        df_final = parse_survey_xml(
            df=df_final,
            logger=logger,
            source_col=source_binary_col,
            target_col="respuestas_encuesta"
        )
        logger.info("Función 'parse_survey_xml' aplicada exitosamente.")

    # --- Creación de columnas de partición (Año/Mes/Día) ---
    partition_conf = sigo_conf.get('partition_config_silver', {}).get(endpoint_key)
    partition_columns = []
    if partition_conf:
        source_date_col = partition_conf.get("source_date_column")
        if source_date_col and source_date_col in df_final.columns:
            df_final = df_final.withColumn("anio", F.year(F.col(source_date_col)))
            df_final = df_final.withColumn("mes", F.month(F.col(source_date_col)))
            df_final = df_final.withColumn("dia", F.dayofmonth(F.col(source_date_col)))
            partition_columns = ["anio", "mes", "dia"]
            logger.info("Columnas de partición 'anio', 'mes', 'dia' creadas desde '%s'.", source_date_col)
        else:
            logger.warning(
                "La columna fuente para particionamiento '%s' no se encontró. La tabla no será particionada.",
                source_date_col)

    # --- ESCRITURA EN CAPA SILVER ---
    logger.info("Deduplicando los datos fuente para asegurar una única fila por llave primaria antes del MERGE.")
    window_spec = Window.partitionBy(final_pk_column).orderBy(F.col("fecha_modificacion").desc())
    df_ranked = df_final.withColumn("rank", F.row_number().over(window_spec))
    df_deduplicated = df_ranked.filter(F.col("rank") == 1).drop("rank")

    df_final = df_deduplicated

    silver_table_path = resolve_full_table_path(silver_table_name)
    is_full_load = not DeltaTable.isDeltaTable(spark, silver_table_path)
    write_to_silver_table(
        spark=spark,
        df=df_final,
        table_name=silver_table_name,
        target_path=silver_table_path,
        pk_column=final_pk_column,
        logger=logger,
        is_full_load=is_full_load,
        partition_columns=partition_columns
    )

    logger.info("Proceso de TRANSFORMACIÓN (Bronce -> Plata) para '%s' completado exitosamente.", endpoint_key)

except Exception as e:
    logger.error("Error crítico en el proceso de TRANSFORMACIÓN para el endpoint '%s'.", endpoint_key, exc_info=True)
    raise e