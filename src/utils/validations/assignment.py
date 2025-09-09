import pyspark.sql.functions as F

from src.project import task_init

spark, _, conf, docs = task_init()

MASTER_CLIENTS = conf.silver.tables.maestro_clientes_consolidado
TABLE_CLIENT_PROFILING_FILTERED = conf.capullo.tables.client_profiling_filtered


# COMMAND ----------

# agrego asignacion de task por medio de la segmentacion de clientes task que no se procesan por csv, pero tienen "type_asignation" dentro de la atomic task
# profiling, country, offices

def client_assignments(df_task):
    # trae clientes de profiling o de la tabla maestro_cliente_unificado
    df_client_profiling = (
        spark.table(TABLE_CLIENT_PROFILING_FILTERED)
        .select(
            F.col("pais_cd").alias("country"),
            F.col("cliente_id").alias("client_id"),
            F.col("mongo_id").alias("name_profile"),
            F.col("perfil_cd")
        ).distinct()
    )

    df_master_client = (
        spark.table(MASTER_CLIENTS)
        .select(
            F.col("pais_cd").alias("country"),
            F.col("cliente_id").alias("client_id"),
            F.col("oficina_de_ventas_id").alias("offices")
        ).distinct()
    )

    # Filtra las tareas atómicas con tipo "profiling"
    df_profiling_filter = (
        df_task.where(
            (F.col("type_asignation") == "profiling") &
            (F.col("name_profile").isNotNull())
        ).join(
            df_client_profiling,
            on=["country", "name_profile"],
            how="inner"
        )
    )

    df_profiling = df_profiling_filter.select(
        F.col("country").alias("country_cd"),
        F.col("client_id"),
        F.col("_id").alias("task_id"),
        F.lit("profiling").alias("type_assignment")
    )

    # Asignación de tipo "oficinas"
    df_agencies = (
        df_task.where(
            (F.col("type_asignation") == "office") &
            (F.size(F.col("offices")) > 0)
        ).withColumn("offices", F.explode(F.col("offices")))
        .join(
            df_master_client,
            on=["country", "offices"],
            how="inner"
        ).select(
            F.col("country").alias("country_cd"),
            F.col("client_id"),
            F.col("_id").alias("task_id"),
            F.lit("office").alias("type_assignment")
        ).distinct()
    )

    # Asignación de tipo "pais"
    ds_country = (
        df_task.where(
            (F.col("type_asignation") == "country") &
            (F.col("country").isNotNull()) &
            (F.trim(F.col("url_file_clients")) == "")
        ).join(
            df_master_client,
            on=["country"],
            how="inner"
        ).select(
            F.col("country").alias("country_cd"),
            F.col("client_id"),
            F.col("_id").alias("task_id"),
            F.lit("country").alias("type_assignment")
        )
    )

    # Unificación de todos los tipos de asignaciones
    df_clients_profiling = (
        df_profiling.unionByName(
            df_agencies
        ).unionByName(
            ds_country
        )
    )

    return df_clients_profiling