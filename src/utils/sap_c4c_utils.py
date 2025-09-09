import logging
import requests
import base64
import binascii
import xml.etree.ElementTree as ET
from typing import Optional
from pyspark.sql import functions as F
from pyspark.sql import types as T
from requests.auth import HTTPBasicAuth
from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable


class APIRequestError(Exception):
    """Excepción para errores en las peticiones a la API."""
    pass


def make_api_request(method: str, url: str, **kwargs) -> requests.Response:
    try:
        response = requests.request(method, url, **kwargs)
        response.raise_for_status()
        return response
    except requests.exceptions.HTTPError as http_err:
        raise APIRequestError(f"Error HTTP: {http_err.response.status_code} - {http_err.response.text}") from http_err
    except requests.exceptions.RequestException as req_err:
        raise APIRequestError(f"Error de Petición: {req_err}") from req_err


def fetch_odata_collection(base_url: str, auth: HTTPBasicAuth, headers: dict, params: dict,
                           logger: logging.Logger) -> list:

    """
    Recupera todos los registros de un endpoint OData que utiliza paginación con '__next'.
    """
    all_results = []

    local_params = params.copy()
    if "$format" not in local_params:
        local_params["$format"] = "json"

    if local_params.get("$filter"):
        logger.info("Aplicando filtro de OData: %s", local_params['$filter'])

    logger.info("Petición a la API, obteniendo página 1...")
    response = make_api_request("GET", base_url, headers=headers, auth=auth, params=local_params, timeout=300)
    data = response.json()
    records = data.get('d', {}).get('results', [])
    all_results.extend(records)

    next_page_url = data.get('d', {}).get('__next')
    page_num = 2

    # --- Bucle para las páginas siguientes ---
    while next_page_url:
        logger.info("Petición a la API, obteniendo página %d...", page_num)
        response = make_api_request("GET", next_page_url, headers=headers, auth=auth, timeout=300)
        data = response.json()
        records = data.get('d', {}).get('results', [])
        all_results.extend(records)

        # Actualizar el enlace para la siguiente iteración
        next_page_url = data.get('d', {}).get('__next')
        page_num += 1

    return all_results


def write_to_silver_table(spark: SparkSession, df: DataFrame, table_name: str, target_path: str, pk_column: str,
                           logger: logging.Logger, is_full_load: bool, partition_columns: list = None):
    """
    Escribe en una tabla Silver. Usa 'overwrite' para cargas completas y 'merge' para incrementales.
    """

    logger.info("Iniciando escritura en la capa Silver para la tabla '%s'.", table_name)
    writer = df.write.format("delta").option("mergeSchema", "true")

    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
        logger.info("La tabla será particionada por: %s", ", ".join(partition_columns))

    if is_full_load:
        logger.warning("Modo de carga completa detectado. Se usará 'overwrite' para mayor eficiencia.")
        writer.mode("overwrite").option("path", target_path).saveAsTable(table_name)
        logger.info("Escritura con 'overwrite' completada para '%s'.", table_name)
    else:
        # La lógica de MERGE se usa solo para las cargas incrementales
        if not DeltaTable.isDeltaTable(spark, target_path):
            logger.error(
                "Error: Se intentó hacer un MERGE en la tabla '%s' pero no existe. Ejecute primero una carga completa.",
                table_name)
            raise FileNotFoundError(f"La tabla Delta de destino {table_name} no existe para una carga incremental.")
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

        delta_target = DeltaTable.forPath(spark, target_path)
        condition = f"target.{pk_column} = source.{pk_column}"

        logger.info("Realizando operación MERGE. Condición: %s", condition)

        delta_target.alias("target").merge(
            source=df.alias("source"),
            condition=condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        logger.info("Operación MERGE para '%s' completada exitosamente.", table_name)


def parse_survey_xml(df: DataFrame, logger: logging.Logger, source_col: str = "representation_binary_object",
                     target_col: str = "respuestas_encuesta") -> DataFrame:
    """
    Aplica un UDF para decodificar Base64, parsear XML y extraer preguntas y respuestas a una columna MAP.
    """

    def _decode_and_parse_xml(base64_string: str) -> Optional[dict]:
        if not base64_string:
            return None

        try:
            decoded_xml = base64.b64decode(base64_string).decode('utf-8')
            root = ET.fromstring(decoded_xml)

            questions_and_answers = {}
            for question_node in root.findall('.//question'):
                title_node = question_node.find('title')
                answer_node = question_node.find('.//answer/value')
                if answer_node is None:
                    answer_node = question_node.find('.//answer/text')
                if title_node is not None and title_node.text:
                    question_title = title_node.text.strip()
                    answer_text = answer_node.text.strip() if answer_node is not None and answer_node.text else None
                    questions_and_answers[question_title] = answer_text

            return questions_and_answers

        except (binascii.Error, ET.ParseError, AttributeError) as e:
            logger.warning(f"No se pudo parsear un registro de encuesta. Error: {e}. Se devolverá null.")
            return None

    parse_xml_udf = F.udf(_decode_and_parse_xml, T.MapType(T.StringType(), T.StringType()))

    logger.info(f"Parseando XML con UDF desde '{source_col}' hacia la nueva columna mapa '{target_col}'.")
    df_transformed = df.withColumn(target_col, parse_xml_udf(F.col(source_col)))

    if target_col != source_col:
        df_transformed = df_transformed.drop(source_col)

    return df_transformed