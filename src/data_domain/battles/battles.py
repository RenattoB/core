# Databricks notebook source

# COMMAND ----------
from src.project import task_init

import pyspark.sql.functions as F
import pyspark.sql.types as T
import os

from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.utils.validations.assignment import client_assignments  # utils
from functools import reduce


# COMMAND ----------
spark, dbutils, conf, docs = task_init()

SILVER_PATH_BATTLES_URI = conf.dls.dls_battle_uri
TABLE_MONGO_SYNC_BATTLES = conf.mongo_table.backoffice.battles
TABLE_SILVER_BATTLES_COMPACT = conf.silver.tables.battles_compact
TABLE_SILVER_BATTLES_EXPLODED = conf.silver.tables.battles_exploded

# COMMAND ----------
# Read battle directly from mongo sync
df_battles = spark.read.table(TABLE_MONGO_SYNC_BATTLES)

if df_battles.isEmpty():
    dbutils.notebook.exit("No battles to process")

# COMMAND ----------
# Write battles compact
df_battles_compact = df_battles.select(
    F.col("_id").alias("batalla_id"),
    F.col("battle").alias("batalla_txt"),
    F.col("country").alias("pais_cd"),
    F.col("regions").alias("regiones_comerciales_struct_array"),
    F.col("channels").alias("canal_cd_array"),
    F.when(F.col("prioritized"), 1)
    .otherwise(0)
    .alias("batalla_priorizada_flag"),
    F.col("products.necessity").cast(
        T.IntegerType()).alias("necesidad_materiales_val"),
    F.col("products.details").alias("material_id_array"),
    F.col("created_at").alias("timestamp_creacion_utc_ts"),
    F.col("updated_at").alias("timestamp_modificacion_utc_ts"),
    F.col("created_by").alias("email_creador_txt"),
    F.col("updated_by").alias("email_ultimo_modificador_txt"),
    F.col("profiling.id").alias("perfil_id"),
    F.col("profiling.profile").alias("perfil_nombre_txt"),
    F.col("profiling.description").alias("perfil_descripcion_txt"),
    F.col("profiling.total_clients").cast(
        T.IntegerType()).alias("total_clientes_val"),
    F.col("type").alias("type_asignation"),
    F.col("offices"),
    F.col("url_file_clients"),
)

write_to_datalake(
    df_battles_compact,  
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")  
    ),
    full_table_name=TABLE_SILVER_BATTLES_COMPACT,  
    full_table_path=resolve_full_table_path(TABLE_SILVER_BATTLES_COMPACT)  
)
# COMMAND ----------
# Write battles exploded
df_battles_exploded = df_battles.select(
    F.col("_id").alias("batalla_id"),
    F.col("battle").alias("batalla_txt"),
    F.when(F.col("profiling").isNotNull(), F.col("profiling.id"))
    .otherwise(F.lit(None))
    .alias("perfil_id"),
    F.when(F.col("profiling").isNotNull(), F.col("profiling.profile"))
    .otherwise(F.lit(None))
    .alias("perfil_nombre_txt"),
    F.col("country").alias("pais_cd"),
    F.when(F.col("prioritized") == True, 1)
    .otherwise(0)
    .alias("batalla_priorizada_flag"),
    F.col("products.necessity").cast(
        T.IntegerType()).alias("necesidad_materiales_val"),
    F.to_timestamp(F.col("created_at")).alias("timestamp_creacion_utc_ts"),
    F.to_timestamp(F.col("updated_at")).alias("timestamp_modificacion_utc_ts"),
    F.col("created_by").alias("email_creador_txt"),
    F.col("updated_by").alias("email_ultimo_modificador_txt"),
    F.explode(F.col("products.details")).alias("material_id"),
    F.col("offices"),
    F.col("url_file_clients"),
    F.col("type").alias("type_asignation")
)

# COMMAND ----------
# generate, data for type: country, profiling, office
df_battle_assignment = (
    df_battles_exploded.select(
        F.col("batalla_id").alias("_id"),
        F.col("pais_cd").alias("country"),
        F.lower(F.col("type_asignation")).alias("type_asignation"),
        F.expr("transform(offices, x -> x.salesoffice)").alias("offices"),
        F.col("offices").alias("org_offices"),
        F.col("perfil_id").alias("name_profile"),
        F.when(F.col("url_file_clients").isNull(), "").otherwise(
            F.col("url_file_clients")).alias("url_file_clients")
    ).distinct()
)



df_battle_client_assignments = (
    client_assignments(df_battle_assignment).select(
        F.col("country_cd").alias("pais_cd"),
        F.col("client_id"),
        F.col("task_id").alias("batalla_id"),
        F.col("type_assignment")
    )
)

# COMMAND ----------
# generate, data for type: csv

# SILVER_PATH_BATTLES_URI should contain atomic task
# files in the following folder structure:
#
# costumers_battles/
#   {country_cd}/
#     in/
#       {task_id}/
#         {ingestion_date}.csv
# e.g.
#   costumers_battles/GT/in/task_id=651af14985d6542815774183/2023-10-02.csv
# for this process to take it.
print(SILVER_PATH_BATTLES_URI)
dls_battle_dfs = []
for country_fileinfo in dbutils.fs.ls(SILVER_PATH_BATTLES_URI):
    country_path = country_fileinfo[0]
    print(f"Reading {country_path}")
    country_cd = country_path.split("/")[-2]
    input_country_path = f"{country_path}in/"
    if len(dbutils.fs.ls(input_country_path)) == 0:
        continue
    dls_battle_dfs.append(
        spark.read.option("header", "true")
        .csv(input_country_path)
        .withColumn("country_cd", F.lit(country_cd))
        .select(
            "country_cd",
            "client_id",
            "battle_id",
        )
    )


dls_battles_df = (
    reduce(
        lambda left, right: left.unionByName(right), dls_battle_dfs
    ).dropDuplicates()
)

df_battles_csv = (
    dls_battles_df.select(
        F.col("country_cd").alias("pais_cd"),
        F.col("client_id"),
        F.col("battle_id").alias("batalla_id"),
        F.lit("csv").alias("type_assignment")
    )
)

# COMMAND ----------
# union df_battle_client_assignments with df_battles_csv
df_battle_client_assignments = (
    df_battle_client_assignments.unionByName(
        df_battles_csv
    )
)

# calcula el conteo de los registros.
df_client_count = (
    df_battle_client_assignments
    .groupBy("pais_cd", "type_assignment")
    .agg(F.countDistinct("client_id").alias("client_count"))
)



# COMMAND ----------
df_battles_client = (
    df_battles_exploded.join(
        df_battle_client_assignments,
        on=["pais_cd", "batalla_id"],
        how="left"
    )
    .drop("type_assignment")
    .withColumnRenamed("client_id", "cliente_id")
)

write_to_datalake(
    df_battles_client,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")
    ),
    full_table_name=TABLE_SILVER_BATTLES_EXPLODED,
    full_table_path=resolve_full_table_path(TABLE_SILVER_BATTLES_EXPLODED),
)