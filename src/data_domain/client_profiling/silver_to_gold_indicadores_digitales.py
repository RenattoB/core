# Databricks notebook source

from functools import reduce

import pyspark.sql.functions as F

# COMMAND ----------
import pyspark.sql.types as T
from pyspark.sql import DataFrame
from pyspark.sql.utils import AnalysisException

from src.project import task_init
from pycoritas.utils.tz import get_current_date
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# COMMAND ----------
spark, _, conf, docs = task_init()

# Registros guardados del proceso previo
SILVER_TABLE_CLIENT_PROFILING = conf.silver.tables.client_profiling
# Maestro de indicadores donde se obtendrán algunos de los indicadores para el perfil
SILVER_TABLE_MAESTRO_INDICADORES = conf.commercial.tables.maestro_indicadores_mes_actual
# Tabla que guarda el histórico de perfiles
TABLE_CLIENT_PROFILING_FILTERED = conf.capullo.tables.client_profiling_filtered
# Tabla temporal que guarda la última foto de los perfiles registrados
TABLE_CLIENT_PROFILING_TEMPORAL = conf.silver.tables.client_profiling_temporal

DATALAKE_CONTAINER_NAME = conf.silver.datalake.container_name
DATALAKE_STORAGE_ACCOUNT_NAME = conf.silver.datalake.storage_account_name

# COMMAND ----------
maestro_indicadores_df = spark.read.table(SILVER_TABLE_MAESTRO_INDICADORES)
profiles_to_process_df = spark.read.table(SILVER_TABLE_CLIENT_PROFILING)

current_date_str = get_current_date().strftime("%Y-%m-%d")

key_columns = ["perfil_cd", "mongo_id"]

columns_to_save = ["cliente_id", "perfil_cd", "mongo_id", "fecha_dt", "pais_cd"]

interes_columns = [
    "pais_cd",
    "cliente_id",
    "estrellas_txt",
    "cajas_fisicas_val",
    "oficina_de_ventas_id",
    "semaforo_pepsi_cd",
    "region_comercial_id",
    "ruta_id",
    "cajas_fisicas_prom_u3m_val",
    "facturacion_por_entrega_prom_u3m_val",
    "cajas_por_entrega_prom_u3m_val",
    "porcentaje_facturacion_digital_ponderado_u3m_val",
    "canal_cd",
    "distancia_minima_metros_bares_val",
    "distancia_minima_metros_deportes_val",
    "distancia_minima_metros_educacion_basica_val",
    "distancia_minima_metros_educacion_superior_val",
    "distancia_minima_metros_salud_val",
    "distancia_minima_metros_turismo_val",
]

profile_columns = [
    "mongo_id",
    "perfil_cd",
    "parametro_caracteristica_cd",
    "operador_caracteristica_cd",
    "valor_caracteristica_val",
    "operador_logico_caracteristica_cd",
    "pais_cd",
]

column_dtypes = [
    {"parametro_caracteristica_cd": col_name, "col_type": col_type}
    for col_name, col_type in maestro_indicadores_df.dtypes
    if col_name in interes_columns
]

data_dtypes_df = spark.createDataFrame(column_dtypes)

# add column to identify data type of maestro_indicadore's columns
client_profile_processed = profiles_to_process_df.join(
    F.broadcast(data_dtypes_df), on="parametro_caracteristica_cd", how="inner"
)


# COMMAND ----------
def create_sql_clause(parameter, value, operator, col_type):
    """
    Genera la cláusula SQL en base a la columna, la lista de valores y el operador.
    """
    if col_type == "string":
        # Para string, asumimos IN / NOT IN
        value = [single_value.replace('"', '"').upper() for single_value in value]
        conector = "IN" if operator == "=" else "NOT IN"
        sql_clause = f"{parameter} {conector} {tuple(value)}"
        if len(value) == 1:
            # Quita la coma si es un solo valor
            sql_clause = sql_clause.replace(",", "")
    else:
        # Para tipos no string, usamos directamente el operador (>, <, =, !=, etc.)
        value = value[0]
        sql_clause = "True" if (value.isalpha()) else f"{parameter} {operator} {value}"
    return sql_clause


create_sql_clause_udf = F.udf(create_sql_clause, T.StringType())

client_profile_processed = client_profile_processed.select(
    *profile_columns,
    create_sql_clause_udf(
        "parametro_caracteristica_cd",
        "valor_caracteristica_val",
        "operador_caracteristica_cd",
        "col_type",
    ).alias("sql_clause"),
)

# COMMAND ----------
# Armando el query por cada perfil según cada indicador definido
client_profile_processed = client_profile_processed.withColumn(
    "sql_clause", F.concat_ws(" ", F.col("sql_clause"), F.lit("and"))
)

client_profile_processed = client_profile_processed.groupBy(
    *key_columns, "pais_cd"
).agg(F.collect_list("sql_clause").alias("sql_clause"))

sql_clauses = client_profile_processed.select("sql_clause").collect()
profiles = client_profile_processed.select("perfil_cd").collect()
mongo_keys = client_profile_processed.select("mongo_id").collect()

sql_clauses = [" ".join(x[0]) for x in sql_clauses]
profiles = [p[0] for p in profiles]
mongo_keys = [k[0] for k in mongo_keys]

# Se recorta el ' and' final
sql_clauses = [
    f"CASE WHEN {sql_clause[:-3]} THEN 1 ELSE 0 END" for sql_clause in sql_clauses
]

display(client_profile_processed)

# Se crea un arreglo de dataframes con los datos filtrados por cada perfil
dataframes = [
    maestro_indicadores_df.select(
        "*",
        F.lit(profile).alias("perfil_cd"),
        F.lit(mongo_key).alias("mongo_id"),
        F.lit(current_date_str).alias("fecha_dt"),
        F.expr(f"{sql_clause}").alias("perfil_flag"),
    )
    .filter("perfil_flag == 1")
    .select(*columns_to_save)
    for sql_clause, profile, mongo_key in zip(sql_clauses, profiles, mongo_keys)
]

# COMMAND ----------
# Validación si la data entrante se encuentra en el histórico
profile_ids = profiles_to_process_df.select("mongo_id").distinct()

try:
    df_recorded = spark.read.table(TABLE_CLIENT_PROFILING_FILTERED)

    if not df_recorded.rdd.isEmpty():
        df_recorded = df_recorded.join(profile_ids, on="mongo_id", how="anti")

except AnalysisException:
    print("There is no historical data to read at this time")
    df_recorded = None

# COMMAND ----------
clientes_sin_peticion_borrado = (
    maestro_indicadores_df.select("cliente_id", "peticion_borrado_central_flag")
    .distinct()
    # El comportamiento de peticion_borrado_central_flag se cambió:
    .filter(~F.col("peticion_borrado_central_flag"))
    .drop("peticion_borrado_central_flag")
)

profile_original = profiles_to_process_df.select(*key_columns).distinct()

# Validación si los clientes hicieron match con las caracteristicas
if len(dataframes) == 0:
    # Si no hubo coincidencias con ningún perfil
    client_profiling_temporal = profile_original.withColumn("total_clients", F.lit(0))
else:
    client_profile_updated_df = reduce(DataFrame.unionByName, dataframes)

    # Se agrega validación de peticion de borrado flag
    client_profile_updated_df = client_profile_updated_df.join(
        clientes_sin_peticion_borrado, on="cliente_id", how="inner"
    )

    profile_filtered = client_profile_updated_df.select(*key_columns).distinct()
    client_profiling_temporal = client_profile_updated_df.groupBy(*key_columns).agg(
        F.count("cliente_id").alias("total_clients")
    )

    try:
        # En lugar de df_recorded.count() > 0, verificamos si no es None y si no está vacío
        if df_recorded is not None and not df_recorded.rdd.isEmpty():
            # Usar unionByName
            client_profile_updated_df = client_profile_updated_df.unionByName(
                df_recorded
            )
    except Exception:
        print("No historical data to use on union")

    # Si hay perfiles que no tuvieron clientes
    if profile_original.count() > profile_filtered.count():
        profile_not_filtered = profile_original.join(
            profile_filtered, how="anti", on=key_columns
        ).withColumn("total_clients", F.lit(0))

        client_profiling_temporal = client_profiling_temporal.unionByName(
            profile_not_filtered
        )

    # Persistimos la tabla final (histórico) con la unión de df_recorded
    write_to_datalake(
        client_profile_updated_df,
        (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
        full_table_name=TABLE_CLIENT_PROFILING_FILTERED,
        full_table_path=resolve_full_table_path(TABLE_CLIENT_PROFILING_FILTERED),
        retention_days=7,
    )
    

# COMMAND ----------
# Tabla que se utiliza para ser enviada a la colección de mongo
# Dicho guardado se realiza en el siguiente proceso
write_to_datalake(
    client_profiling_temporal,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")),
    full_table_name=TABLE_CLIENT_PROFILING_TEMPORAL,
    full_table_path=resolve_full_table_path(TABLE_CLIENT_PROFILING_TEMPORAL),
    retention_days=7,
)