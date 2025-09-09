# Databricks notebook source
# MAGIC %pip install openpyxl==3.0.10
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.pandas as ps

from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import normalize_string

from functools import reduce
from pathlib import Path
from pyspark.sql.window import Window
from dateutil.relativedelta import relativedelta
from datetime import datetime as dt

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.tz import get_current_date_str
from pycoritas.orchestration.databricks import resolve_full_table_path

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

# se ha destinado un blob denominado "external-files", 
# en este blob se encuentra una carpeta para rn y dentro de ella una carpeta para cada pais respectivamente. 
# En esta carpeta se guarda un excel con distintas hojas que contienen desde los clientes y/o equipos que deben excluirse, informacion de las metas para cada tipo de equipo frio hasta detalles del status del equipo.

#variables generales
workflow_filter_dt = get_current_date_str()
cierre_mes = conf.cierre_mes
# Ruta base de los archivos
base_path_files = (f"{conf.dls.dls_uri_files_cold_machine}{conf.folder_rn_criterion}/")
file_names = "criterios_rojomasnegro_"

# Tabla de salida en Silver
silver_full_table_name = conf.silver.tables.equipo_frio_criterios

if conf.cierre_mes:
    # will use last month last day date
    workflow_filter_dt = (
        dt.strptime(
            workflow_filter_dt,
            conf.analysis_day_format,
        ).replace(day=1)
        - relativedelta(days=1)
    ).strftime(
        conf.analysis_day_format
    )  # se cambia la fecha de ejecucion si se da el caso de que sea un

logger.info("Fecha de ejecución: %s", workflow_filter_dt)
logger.info("Tabla de destino: %s", silver_full_table_name)
logger.info("read file path: %s", base_path_files)

# COMMAND ----------
# creo una funcion que verifica si el path existe ya que algunos paises
# no tienen estas configuraciones, o si en algun momento necsitan otro pais
# con qu exista en la ruta el pais lo tomara en cuenta. 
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
# esta funciono lo que hace es agarrar cada hoja, del aexcel y hacer un tipo unpivot, agarrar
# cada columna y convertirolo en fila agrupando su tuplas.
def excel_sheet_to_table(df, sheet_name, country):
    window_spec = Window.orderBy(F.monotonically_increasing_id())
    df_with_id = df.withColumn("id", F.row_number().over(window_spec))

    melted_cols = [
        df_with_id.select(
            F.lit(country.upper()).alias("country_cd"),
            F.lit(normalize_string(sheet_name)).alias("criterio"),
            F.col("id").alias("id_fila"),
            F.lit(normalize_string(col)).alias("id_columna"),
            F.col(col).alias("valor")
        )
        for col in df.columns
    ]

    return (
        reduce(lambda df1, df2: df1.unionByName(df2), melted_cols)
        .filter(F.col("valor").isNotNull())
    )

# COMMAND ----------
# Fecha de corte en formato YYYYMMDD (sin guiones)
fecha_corte = workflow_filter_dt.replace("-", "")
archivos_criterios = []

#esto lo hara por cada uno de los paises mapeados en el conf
for country, config in conf.country_cold_machine.items():
    country_path = f"{base_path_files}{country}/"
    
    # Si existe, listar archivos y filtrar
    archivos_pais = exist_path(country_path)
    
    archivos_validos = [
        x.path
        for x in archivos_pais
        if file_names in x.name and Path(x.name).stem.split("_")[-1] <= fecha_corte
    ]

    # Si hay archivos válidos para ese país, obtener el más reciente
    if archivos_validos:
        archivo_reciente = sorted(archivos_validos, reverse=True)[0]
        archivos_criterios.append((country, archivo_reciente))        
        print(f"Archivo más reciente para {country} a procesar: {archivo_reciente}")
    else:
        logger.info(f"No se encontraro ruta o archivos válidos para el país: {country}")

# COMMAND ----------
# 3. Leer archivos Excel y convertir a Spark DataFrames (uno por hoja)
for country, excel_path in archivos_criterios:
    # aqui convierto lo que ya viene en cada hoja de excen en un df pero de pandas ehhh..
    # tengo que buscar otra forma de hacerlo ya que muestra una alerta
    criterios_wb = ps.read_excel(excel_path, sheet_name=None, dtype=str)

    # esto lo que hace es del df en formato pandas, lo convertimos en un formato spark
    # pasando el nombre de la hoja y el dataframe de pandas. 
    for sheet_name, pandas_df in criterios_wb.items():
        criterios_wb[sheet_name] = pandas_df.to_spark()

    # additional filters
    criterios_wb["codigo_centralizado"] = criterios_wb["codigo_centralizado"].filter("CODCENTRALIZADO != 'N/A'")

    # Flatten y unir todas las hojas
    criterios_country_df = None
    for sheet_name, sheet_df in criterios_wb.items():
        
        flat_df = excel_sheet_to_table(sheet_df, sheet_name, country)
        criterios_country_df = flat_df if criterios_country_df is None else criterios_country_df.unionByName(flat_df)

    try:
        if not criterios_country_df.isEmpty():
            table_name_pais = f"{silver_full_table_name}_{country.lower()}"
            path_criterios = resolve_full_table_path(table_name_pais)

            logger.info(f"Procesando país: {country}, destino: {table_name_pais}")

            # configuramos el guardado
            writer_placeholder = (
                DataFrameWriterPlaceholder()
                .mode("overwrite")
                .option("mergeSchema", "true")
                .option("overwriteSchema", "true")                
            )

            # vamos a guardar la data, de los excels
            write_to_datalake(
                df=criterios_country_df,
                writer_placeholder=writer_placeholder,
                full_table_name=table_name_pais,
                full_table_path=path_criterios,                
            )

            logger.info(f"✅ Escritura completada para país: {country}")
            spark.sql(f"OPTIMIZE {table_name_pais}")  # Optimize post escritura lo hace el gran Renzo :)

        else:
            logger.warning(f"⚠️ No hay datos para el país: {country}, se omite escritura.")

    except Exception as e:
        logger.error(f"❌ Error al procesar país: {country}", exc_info=True)
        raise e
