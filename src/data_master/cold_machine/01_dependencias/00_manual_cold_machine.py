# Databricks notebook source
# MAGIC %pip install openpyxl==3.0.10
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.pandas as ps

from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import parse_columns
from pyspark.sql.functions import to_date, date_format

from pathlib import Path
from datetime import datetime as dt
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.tz import get_current_date_str
from pycoritas.orchestration.databricks import resolve_full_table_path

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# COMMAND ----------
fecha_referencia_str = get_current_date_str()
fecha_referencia_dt = dt.strptime(fecha_referencia_str, "%Y-%m-%d").date()
country_manual_config = conf.country_cold_machine  # tipo: ojo esta variale esta en el conf, donde coloco varias configuraciones.

file_names = "maestro_equipo_frio_peru_"

# Tabla de salida en Silver, este es por pais pero se tiene que crear una vista
# para consolidar, en el equipo frio base
silver_full_table_name = conf.bronze.tables.carga_manual

logger.info("ruta base: %s", fecha_referencia_dt)

# COMMAND ----------
def exist_path(path):
    try:
        return dbutils.fs.ls(path)
    except Exception as e:
        if "PathNotFound" in str(e) or "The specified path does not exist" in str(e):
            logger.warning(f"[SKIP] Ruta no encontrada: {path}")
            return []
        else:
            raise

# COMMAND ----------
# obtener archivo más reciente de Wellington
# Fecha de corte en formato YYYYMMDD (sin guiones)
fecha_corte = str(fecha_referencia_dt).replace("-", "")
lista_cronologica = []

for country, config in conf.country_cold_machine.items():
    if not config.get("manuality", False):
        continue  # Saltar países donde manuality no es true

    ruta_base = f"{conf.dls.dls_uri_files_cold_machine}{conf.folder_manual_cold_machine}/{country}/"

    archivos_pais = exist_path(ruta_base)

    archivos_validos = [
        x.path
        for x in archivos_pais
        if file_names in x.name and Path(x.name).stem.split("_")[-1] <= fecha_corte
    ]

    # Si hay archivos válidos para ese país, obtener el más reciente
    if archivos_validos:
        archivo_reciente = sorted(archivos_validos, reverse=True)[0]
        lista_cronologica.append((country, archivo_reciente))
        print(f"Archivo más reciente para {country} a procesar: {archivo_reciente}")        
    else:
        logger.info(f"No se encontraro ruta o archivos válidos")

# COMMAND ----------
df_cold_machine_manual = None

for country, archivo_path in lista_cronologica:
    df_files = (
        ps.read_excel(
            archivo_path,
            sheet_name="result",
            dtype=str            
        )
        .to_spark()
        .withColumn("fecha_lectura_dt", F.lit(fecha_referencia_dt))
        .withColumn("pais_cd", F.lit(country.upper()))
        .withColumn("contrato_status_cd", F.col("contrato_status_cd").cast("string"))
        .withColumn("plan_colocacion_cd", F.col("plan_colocacion_cd").cast("string"))
    )

    df_files = df_files.withColumn(        
        "fecha_inicio_asignacion_dt",
        date_format(to_date("fecha_inicio_asignacion_dt"), "yyyy-MM-dd")
    ).withColumn(
        "fecha_ejecucion_dt",
        date_format(to_date("fecha_ejecucion_dt"), "yyyy-MM-dd")
    )

    # Parseo y transformaciones base
    df_files = parse_columns(df_files)

    # Consolidar todos los paises si hubieran mas
    if df_cold_machine_manual is None:
        df_cold_machine_manual = df_files
    else:
        df_cold_machine_manual = df_cold_machine_manual.unionByName(df_files)

# COMMAND ----------
# Lista para acumular las tablas exitosas
tablas_escritas = []
# Solo procesamos países definidos en el diccionario
for pais, config in country_manual_config.items():
    if not config.get("manuality", False):
        continue  # Saltar países donde manuality no es true

    try:
        pais_df = df_cold_machine_manual.where(F.col("pais_cd") == pais.upper())

        if not pais_df.isEmpty():
            table_name_pais = f"{silver_full_table_name}_{pais.lower()}"
            path_pais = resolve_full_table_path(table_name_pais)

            logger.info(f"Procesando país: {pais}, destino: {table_name_pais}")

            # configuramos el guardado
            writer_placeholder = (
                DataFrameWriterPlaceholder()
                .mode("overwrite")
                .option("overwriteSchema", "true")
            )

            # vamos a guardar la data, de los excels
            write_to_datalake(
                df=pais_df,
                writer_placeholder=writer_placeholder,
                full_table_name=table_name_pais,
                full_table_path=path_pais,             
            )

            logger.info(f"✅ Escritura completada para país: {pais}")
            spark.sql(f"OPTIMIZE {table_name_pais}")  # Optimize post escritura lo hace el gran Renzo :)

            # Acumular tabla para la vista
            tablas_escritas.append(f"SELECT * FROM {table_name_pais}")

        else:
            logger.warning(f"⚠️ No hay datos para el país: {pais}, se omite escritura.")

    except Exception as e:
        logger.error(f"❌ Error al procesar país: {pais}", exc_info=True)
        raise e

# COMMAND ----------
# Crear vista final combinada, tengo los archivos por pais pero la vista me sirve para luego consolidar
if tablas_escritas:
    union_query = "\nUNION ALL\n".join(tablas_escritas)
    spark.sql(f"""
        CREATE OR REPLACE VIEW {silver_full_table_name} AS
        {union_query}
    """)
    logger.info(f"✅ Vista {silver_full_table_name} creada con {len(tablas_escritas)} tablas.")
else:
    logger.warning("⚠️ No se creó la vista porque no se escribieron tablas.")