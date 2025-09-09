# Databricks notebook source

# COMMAND ----------

import os
import pyspark.sql.functions as F
from pycoritas.connectors.mongo_db import write_df_to_mongo_optimized
from src.utils.logging_config import get_logger
from src.project import task_init

# Inicialización
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# COMMAND ----------

try:
    accounts_table = conf.api_sigo.endpoints.corporate_accounts.target_table
    mongo_db_name = conf.mongo_care.db
    mongo_collection_name =  conf.mongo_care.corporate_accounts
    mongo_uri = os.environ["MONGO_AD_URI"]

    logger.info(f"Leyendo desde la tabla Silver: {accounts_table}")
    df_to_mongo = spark.read.table(accounts_table).select(
        F.col("cuenta_id").alias("account_id"),
        F.col("pais_txt").alias("country_text"),
        F.col("ciudad").alias("city"),
        F.col("calle").alias("street"),
        F.col("direccion_completa_txt").alias("full_address_text"),
        F.col("telefono_normalizado").alias("normalized_phone"),
        F.col("movil").alias("mobile_phone"),
        F.col("fecha_creacion").alias("creation_date"),
        F.col("fecha_modificacion").alias("modification_date"),
        F.col("clasificacion_cliente_txt").alias("customer_classification"),
        F.col("frecuencia_kut").alias("frecuency_kut")
    )

    logger.info("Iniciando escritura en MongoDB.")
    write_df_to_mongo_optimized(
        df=df_to_mongo.repartition(1024, "account_id"),
        mode="append",
        db=mongo_db_name,
        collection=mongo_collection_name,
        mongo_uri=mongo_uri,
        new_ids="account_id",
        drop_index=False,
        max_batch_size="5120",
    )
    logger.info("Escritura a MongoDB completada.")

except Exception as e:
    logger.error("Error crítico en el proceso de Cuentas (Silver a Mongo).", exc_info=True)
    raise e