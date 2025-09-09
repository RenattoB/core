# Databricks notebook source

# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytz

from requests.auth import HTTPBasicAuth
from datetime import datetime
from dateutil.relativedelta import relativedelta
from delta.tables import DeltaTable

from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.tz import get_current_tz
from src.utils.logging_config import get_logger
from src.utils.sap_c4c_utils import fetch_odata_collection
from src.project import task_init

# Inicialización
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()
endpoint_key = "No definido"

# COMMAND ----------

try:
    # --- Configuración y Parámetros ---
    dbutils.widgets.text("endpoint_key", "", "Key of the endpoint to process from conf.yaml")
    endpoint_key = dbutils.widgets.get("endpoint_key")
    if not endpoint_key: raise ValueError("El parámetro 'endpoint_key' no fue proporcionado.")

    sigo_conf = conf.api_sigo
    endpoint_conf = sigo_conf.endpoints[endpoint_key]
    bronze_table_name = sigo_conf.bronze_tables[endpoint_key]
    silver_table_name = endpoint_conf.target_table

    logger.info("Iniciando INGESTA para el endpoint: '%s'", endpoint_key)
    logger.info("Tabla Bronce destino: %s", bronze_table_name)

    # --- Lógica de Filtro y High-Watermark (leída desde Silver) ---
    silver_table_path = resolve_full_table_path(silver_table_name)
    is_full_load = sigo_conf.get('read_all_records', False)
    high_watermark = None
    if not is_full_load and DeltaTable.isDeltaTable(spark, silver_table_path):
        try:
            logger.info(f"Obteniendo 'high-watermark' desde la tabla: {silver_table_name}")
            watermark_df = spark.read.format("delta").load(silver_table_path).select(
                F.max(F.col("fecha_modificacion")))
            high_watermark = watermark_df.collect()[0][0]
        except Exception as e:
            logger.warning(f"No se pudo leer la 'high-watermark'. Se procederá con carga histórica. Error: {e}")
            high_watermark = None

    if high_watermark:
        watermark_str = high_watermark.strftime('%Y-%m-%dT%H:%M:%SZ')
        date_filter_str = f"EntityLastChangedOn gt datetimeoffset'{watermark_str}'"
        is_full_load = False
    else:
        is_full_load = True
        historical_months = sigo_conf.get('historical_load_months', 6)
        start_date_historical = datetime.now(pytz.utc) - relativedelta(months=historical_months)
        start_date_str = start_date_historical.strftime('%Y-%m-%dT%H:%M:%SZ')
        date_filter_str = f"EntityLastChangedOn ge datetimeoffset'{start_date_str}'"

    # --- Construcción Filtro OData y Autenticación con Key Vault ---
    country_filter_str = ""
    if endpoint_key == "corporate_accounts":
        active_countries = sigo_conf.get('active_countries', [])
        if active_countries:
            country_conditions = [f"CountryCodeText eq '{country}'" for country in active_countries]
            country_filter_str = f"({' or '.join(country_conditions)})"

    all_filters = [f"({date_filter_str})", country_filter_str]
    odata_filter = " and ".join(filter(None, all_filters))

    # --- Extracción (API) ---
    params = {"$filter": odata_filter} if odata_filter else {}
    endpoint_url = sigo_conf.base_url + endpoint_conf.path

    # --- LÓGICA DE KEY VAULT ---
    keyvault_scope = conf.keyvault
    auth_conf = endpoint_conf.get("secrets", sigo_conf.secrets)
    auth = HTTPBasicAuth(
        dbutils.secrets.get(scope=keyvault_scope, key=auth_conf.username),
        dbutils.secrets.get(scope=keyvault_scope, key=auth_conf.password)
    )

    headers = {'Accept': 'application/json', 'Cookie': sigo_conf.cookie}
    api_data = fetch_odata_collection(base_url=endpoint_url, auth=auth, headers=headers, params=params, logger=logger)

    if not api_data:
        logger.warning("La API no retornó datos. No se escribirá en Bronce. Proceso finalizado.")
        dbutils.notebook.exit("No se obtuvieron nuevos datos de la API.")

    # --- Creación de DataFrame Ordenado ---
    all_keys = set().union(*(d.keys() for d in api_data))
    master_columns = sorted(list(all_keys))
    explicit_schema = T.StructType([T.StructField(key, T.StringType(), True) for key in master_columns])
    ordered_data = []
    for row_dict in api_data:
        ordered_row = [row_dict.get(col_name) for col_name in master_columns]
        ordered_data.append(ordered_row)

    record_count = len(api_data)
    df_raw = spark.createDataFrame(ordered_data, schema=explicit_schema)
    logger.info("API retornó %d registros con %d columnas.", record_count, len(df_raw.columns))

    # --- ESCRITURA EN CAPA BRONCE ---
    ingestion_date = datetime.now(get_current_tz()).strftime('%Y-%m-%d')
    df_to_write = df_raw.withColumn("fecha_ingesta", F.lit(ingestion_date))
    bronze_table_path = resolve_full_table_path(bronze_table_name)

    (df_to_write.write.format("delta")
     .mode("append")
     .partitionBy("fecha_ingesta")
     .option("mergeSchema", "true")
     .option("path", bronze_table_path)
     .saveAsTable(bronze_table_name))

    logger.info("Proceso de INGESTA (API -> Bronce) para '%s' completado exitosamente.", endpoint_key)

    # Devolvemos la fecha de ingesta para que el siguiente task sepa qué partición procesar
    logger.info("Estableciendo el valor de tarea 'ingestion_date' a: %s", ingestion_date)
    dbutils.jobs.taskValues.set(key="ingestion_date", value=ingestion_date)

except Exception as e:
    logger.error("Error crítico en el proceso de INGESTA para el endpoint '%s'.", endpoint_key, exc_info=True)
    raise e