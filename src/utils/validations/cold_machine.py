import re
import unicodedata
import pyspark.sql.types as T

from typing import List, Optional, Dict
from pyspark.sql import DataFrame, SparkSession, functions as F

def strip_accents_ascii(s: str) -> str:
    """
    Elimina acentos del texto, dejando solo caracteres ASCII.
    """
    return ''.join(
        c for c in unicodedata.normalize('NFD', s)
        if unicodedata.category(c) != 'Mn'
    )

def normalize_string(s: str) -> str:
    """
    Convierte una cadena a formato normalizado:
    - Minúsculas
    - Reemplaza espacios por guiones bajos
    - Elimina caracteres especiales (excepto guión bajo)
    - Elimina acentos
    """
    return re.sub(r"[^a-z0-9_]", "", strip_accents_ascii(s).lower().replace(" ", "_"))

def parse_columns(df: DataFrame) -> DataFrame:
    """
    Renombra las columnas del DataFrame aplicando normalize_string a cada una.
    Devuelve un nuevo DataFrame con columnas normalizadas.
    """
    new_columns = [normalize_string(c) for c in df.columns]
    print(f"Columnas renombradas: {new_columns}")
    return df.toDF(*new_columns)

# COMMAND ----------
# Lectura y transformación del maestro de clientes actual al schema requerido del maestro de clientes deprecado
# Esto para evitar problemas con la data historica utilizada dentro de los flujos de BI
def transform_maestro_cliente(df_client):

    # Columnas que si se presentan en ambos maestros de clientes
    common_columns = [
        "cliente_id",
        "organizacion_de_ventas_id",
        "organizacion_de_ventas_txt",
        "mercado_cd",
        "mercado_txt",
        "canal_cd",
        "canal_txt",
        "subcanal_cd",
        "subcanal_txt",
        "etiqueta_cd",
        "etiqueta_txt",
        "oficina_de_ventas_id",
        "oficina_de_ventas_txt",
        "ruta_id",
        "ruta_txt",
        "ruta_tipo_cd",
        "estrellas_txt",
        "clasificacion_abc_cd",
        "canal_de_distribucion_cd",
        "canal_de_distribucion_txt",
        "sector_cd",
        "region_comercial_id",
        "region_comercial_txt",
        "centro_suministrador_id",
        "ruta_supervisor_id",
        "ruta_supervisor_txt",
        "credit_days_val",
        "longitud_val",
        "latitud_val",
        "plan_visitas_frecuencia_cd",
        "pais_cd",
        "fecha_creacion_dt",
    ]

    # Listado de columnas del actual maestro que son boolean y deben ser cambiados a string
    boolean_to_string_columns = [
        "peticion_borrado_central_flag",
        "frecuencia_activa_flag",
        "frecuencia_flag",
        "entrega_inmediata_flag",
        "cliente_loyalty_flag",
        "enrolamiento_flag",
    ]

    # Columnas que no se encuentran dentro del nuevo maestro de clientes pero sí en el antiguo
    missing_columns = {
        "cliente_comercial_id": T.StringType(),
        "cliente_comercial_sid": T.IntegerType(),
        "region_logistica_id": T.StringType(),
        "subregion_comercial_cd": T.StringType(),
        "subregion_comercial_txt": T.StringType(),
        "grupo_agencia_cd": T.StringType(),
        "grupo_agencia_txt": T.StringType(),
        "canal_oficina_cd": T.StringType(),
        "canal_oficina_txt": T.StringType(),
        "oficina_de_ventas_ajustada_txt": T.StringType(),
        "creation_dt": T.StringType(),
        "canal_enrolamiento_pc_cd": T.StringType(),
        "numero_telefonico_pc_txt": T.StringType(),
        "enrolamiento_pc_flag": T.IntegerType(),
        "linea_kmc_id": T.StringType(),
        "numero_dpi_kmc_id": T.StringType(),
        "fecha_enrolamiento_kmc_dt": T.DateType(),
        "divisa_linea_kmc_cd": T.StringType(),
        "limite_linea_kmc_val": T.FloatType(),
        "estado_linea_kmc_cd": T.StringType(),
        "fecha_cancelacion_linea_kmc_dt": T.DateType(),
        "enrolamiento_kmc_flag": T.IntegerType(),
        "peticion_borrado_central_flag": T.StringType(),
        "fecha_enrolamiento_pc_dt": T.StringType(),
        "dias_credito_val": T.IntegerType(),
    }

    maestro_clientes_nuevo = (
        df_client        
        .select(
            F.col("sociedad_de_ventas_id").alias("sociedad_de_ventas_cliente_id"),
            *[F.col(col) for col in common_columns]
        )
        .dropDuplicates(["cliente_id"])
        .drop("sociedad_de_ventas_cliente_id")
    )

    for col_name, col_type in missing_columns.items():
        maestro_clientes_nuevo = maestro_clientes_nuevo.withColumn(
            col_name, F.lit(None).cast(col_type)
        )

    for col_name in boolean_to_string_columns:
        if col_name in maestro_clientes_nuevo.columns:
            maestro_clientes_nuevo = maestro_clientes_nuevo.withColumn(
                col_name, F.col(col_name).cast(T.StringType())
            )

    column_casts = {
        "credit_days_val": T.StringType(),
        "latitud_val": T.DoubleType(),
        "longitud_val": T.DoubleType(),
        "fecha_creacion_dt": T.DateType(),
    }

    for col_name, col_type in column_casts.items():
        if col_name in maestro_clientes_nuevo.columns:
            maestro_clientes_nuevo = maestro_clientes_nuevo.withColumn(
                col_name, F.col(col_name).cast(col_type)
            )

    # Return the final transformed DataFrame
    return maestro_clientes_nuevo

def generic_cold_machine_union(
    spark: SparkSession,
    base_table_name: str,
    config_cold_machine: Dict,
    fecha_dt: Optional[str] = None,
    list_column: Optional[List[str]] = None
) -> Optional[DataFrame]:
    """
    Une tablas particionadas por país bajo un prefijo común.
    
    Parámetros:
    ----------
    spark : SparkSession
        Sesión activa de Spark.
    base_table_name : str
        Prefijo base del nombre de la tabla (sin el código de país al final).
    config_cold_machine : Dict
        Diccionario con configuración por país.
    fecha_dt : str, opcional
        Fecha a filtrar en la columna 'fecha_ejecucion_dt'.
        Si es None, no se filtra por fecha.
    list_column : list[str], opcional
        Lista de columnas a seleccionar. Si es None, se seleccionan todas.

    Retorna:
    -------
    DataFrame o None
    """
    dfs = []

    for pais, config in config_cold_machine.items():
        if not config.get("sales_org"):
            continue  # Sin flujo de equipo frío para este país

        nombre_tabla = f"{base_table_name}_{pais}"

        try:
            df = spark.table(nombre_tabla)

            # Filtro opcional por fecha
            if fecha_dt is not None:
                df = df.where(F.col("fecha_ejecucion_dt") == fecha_dt)

            # Selección opcional de columnas
            if list_column:
                df = df.select(*list_column)

            dfs.append(df)

        except Exception as e:
            print(f"No se pudo leer la tabla {nombre_tabla}: {e}")

    if not dfs:
        print(f"No se encontraron tablas válidas para {base_table_name}")
        return None

    # Unión de todos los DataFrames por nombre de columnas
    df_union = dfs[0]
    for df in dfs[1:]:
        df_union = df_union.unionByName(df, allowMissingColumns=True)

    return df_union