# Databricks notebook source
# COMMAND ----------
import os

import pyspark.sql.functions as F
from pymongo import UpdateMany
from pyspark.sql import DataFrame
from src.project import task_init
from pycoritas.utils.tz import get_current_date
from pycoritas.connectors.mongo_db import update_collection, write_df_to_mongo
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# COMMAND ----------
spark, _, conf, docs = task_init()

# Ajustar variables de configuración para persistir
MONGO_DATA_MASTER_CLIENT_PROFILING = conf.mongo_table.data_master.client_profiling
SILVER_TABLE_CLIENT_PROFILING = conf.silver.tables.client_profiling
DATALAKE_CONTAINER_NAME = conf.silver.datalake.container_name
DATALAKE_STORAGE_ACCOUNT_NAME = conf.silver.datalake.storage_account_name
MIN_DAYS_BEFORE_PURGE = 1
MONGO_URI = os.environ["MONGO_AD_URI"]

# COMMAND ----------
# Leemos la colección client_profiling de Mongo
df_client_profiling = spark.read.table(MONGO_DATA_MASTER_CLIENT_PROFILING)


# COMMAND ----------
def purge_profiles_battles(df_client_profiling: DataFrame):
    current_date_str = get_current_date().strftime("%Y-%m-%d")

    # Buscamos registros con status=PROCESSED y deleted_at != null hace 1 día
    df_ids_to_purge = df_client_profiling.filter(
        (F.col("status") == "PROCESSED")
        & (F.col("deleted_at").isNotNull())
        & (
                F.datediff(
                    F.to_date(F.lit(current_date_str), "yyyy-MM-dd"),
                    F.to_date(F.col("deleted_at"), "yyyy-MM-dd"),
                )
                == MIN_DAYS_BEFORE_PURGE
        )
    ).select(
        "_id"
    )

    ids_to_purge = [str(row["_id"]) for row in df_ids_to_purge.collect()]
    
    updates = []
    for purge_id in ids_to_purge:
        query = {"profiling.id": purge_id}
        update = {"$set": {"profiling": {}}}
        updates.append(UpdateMany(query, update))

    # We sent a dataframe even though we are not going to use it
    # Is a requirement of the function for some reason
    if not len(updates) == 0:
        modified_count = update_collection(
            df_ids_to_purge,
            conf.mongo_backoffice.db,
            conf.mongo_backoffice.battles,
            MONGO_URI,
            updates,
        )
        print(f"Total updated documents (battles): {modified_count}")
    else:
        print(f"No documents modified")


# COMMAND ----------
def sync_to_backoffice(df_client_profiling: DataFrame):
    """
    Sincroniza la colección client_profiling con back-office y data-master si se requiere.
    """
    df_client_profiling = df_client_profiling.withColumn(
        "_id", F.concat(F.lit("{ '$oid' : '"), F.col("_id"), F.lit("' }"))
    )
    # Escribimos en back_office.client_profiling
    write_df_to_mongo(
        df_client_profiling,
        "append",
        conf.mongo_backoffice.db,
        conf.mongo_backoffice.client_profiling,
        MONGO_URI,
        "_id",
        True,
    )


# COMMAND ----------
# Si no hay registros con estado PENDING, no será necesario procesar datos
pending_validation = False

# 1) Sincroniza la colección con back_office
sync_to_backoffice(df_client_profiling)

# 2) Purga batallas si aplica
purge_profiles_battles(df_client_profiling)

# 3) Si hay registros, procesamos la parte de “perfil exploded”
if not df_client_profiling.isEmpty():
    profiling_df = df_client_profiling.where(F.col("deleted_at").isNull())


    if not profiling_df.isEmpty():
        # Marcamos que hay pendientes
        pending_validation = True

        # Explode de 'characteristics'
        profiling_df = profiling_df.select(
            "*", F.explode("characteristics").alias("col")
        )
        profiling_df = profiling_df.select("*", "col.*")  # flatten

        # Asegura que _id existe
        profiling_df = profiling_df.select(
            F.col("_id").alias("mongo_id"),
            F.col("profile").alias("perfil_cd"),
            F.col("description").alias("descripcion_txt"),
            F.col("number").alias("numero_caracteristica_val"),
            F.col("parameter").alias("parametro_caracteristica_cd"),
            F.col("operatorname").alias("nombre_operador_caracteristica_cd"),
            F.col("operator").alias("operador_caracteristica_cd"),
            F.col("value").alias("valor_caracteristica_val"),
            F.col("logicoperator").alias("operador_logico_caracteristica_cd"),
            F.col("country").alias("pais_cd"),
            F.col("status").alias("estado_cd"),
            F.col("created_at").alias("fecha_creacion_dt"),
            F.col("created_by").alias("nombre_usuario_creacion_txt"),
            F.col("modified_at").alias("fecha_modificacion_dt"),
            F.col("modified_by").alias("nombre_usuario_modificacion_txt"),
        )

        display(profiling_df)

        # Persistimos en la tabla silver correspondiente
        write_to_datalake(
            profiling_df,
            (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
            full_table_name=SILVER_TABLE_CLIENT_PROFILING,
            full_table_path=resolve_full_table_path(SILVER_TABLE_CLIENT_PROFILING),
            retention_days=7,
        )

# COMMAND ----------
# Para la tarea condicional
dbutils.jobs.taskValues.set(key="pending_validation", value=pending_validation)