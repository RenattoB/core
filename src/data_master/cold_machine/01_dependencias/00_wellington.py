# Databricks notebook source
# MAGIC %pip install openpyxl==3.0.10
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pyspark.pandas as ps

from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import parse_columns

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

file_names = "Vistas_Procesables_CBC_"

# Tabla de salida en Silver
silver_full_table_name = conf.silver.tables.equipo_frio_wellington_file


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
    ruta_base = f"{conf.dls.dls_uri_files_cold_machine_wellington}{country}/"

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
df_wellington_file = None
columnas_base = None

for country, archivo_path in lista_cronologica:
    df_files = (
        ps.read_excel(
            archivo_path,
            sheet_name="Vistas_procesables",
            dtype={"Distancia_desde_instalacion_categorizada": str},
        )
        .to_spark()
        .withColumn("fecha_ejecucion_dt", F.lit(fecha_referencia_dt))
        .withColumn("pais_cd", F.lit(country.upper()))
    )

    # Parseo y transformaciones base
    df_files = parse_columns(df_files)
    df_files = df_files.withColumn("capacidad", F.col("capacidad").cast("double"))

    # Transformaciones específicas por país
    df_files = (
        df_files
        .withColumn("distancia_desde_instalacion_metros", F.col("distancia_desde_instalacion_metros").cast("bigint"))
        .withColumn("aperturas_de_puerta_ultimos7dias", F.col("aperturas_de_puerta_ultimos7dias").cast("bigint"))
    )
    
    df_files = (
        df_files
        .withColumn("id_cliente", 
                    F.lpad(
                        F.regexp_replace(F.col("id_cliente").cast("string"), r"\.0$", ""), 10, "0"
                        )
                    )
    ) 

    # Alinear columnas para consolidar
    if columnas_base is None:
        columnas_base = df_files.columns
    else:
        for col in columnas_base:
            if col not in df_files.columns:
                df_files = df_files.withColumn(col, F.lit(None).cast("string"))  # o el tipo adecuado

        # Asegurar orden de columnas
        df_files = df_files.select(columnas_base)

    # Consolidar
    if df_wellington_file is None:
        df_wellington_file = df_files
    else:
        df_wellington_file = df_wellington_file.unionByName(df_files)

# COMMAND ----------
df_wellington_silver = df_wellington_file.select(
    F.col("ID_Enfriador").cast("string").alias("activo_fijo_id"),
    F.col("Direccion_de_Instalacion").cast("string").alias("direccion_de_instalacion_txt"),
    F.to_timestamp(F.col("Ultima_vez_rastreado")).cast("string").alias("ultima_fecha_lectura_txt"),
    F.col("lastTrackedDateAssessment").cast(T.LongType()).alias("rango_ultima_vez_leido_qty"),
    F.col("Distancia_desde_instalacion_metros").cast("double").alias("distancia_desde_instalacion_metros_val"),
    F.col("distFromInstallAssessment").cast(T.LongType()).alias("perimetro_de_instalacion_val"),
    F.col("Distancia_desde_instalacion_categorizada").cast("string").alias("perimetro_de_instalacion_cd"),
    F.col("Aperturas_de_Puerta_Ultimos7dias").cast("double").alias("apertura_puertas_ultimos_7_dias_qty"),
    F.col("Porcentaje_Bebidas_fuera_de_especificacion_ultimos7dias").cast(T.LongType()).alias("porcentaje_bebidas_val"),
    F.col("TrialName").cast("string").alias("status_cd"),
    F.col("Horas_encendido_prom_ultimos7dias").cast("double").alias("horas_encendido_val"),
    F.col("Ultima_longitud_tomada_por_GPS").cast("float").alias("longitud_de_lectura_val"),
    F.col("Ultima_latitud_tomada_por_GPS").cast("float").alias("latitud_de_lectura_val"),
    F.col("Ultimavezvistopor").cast("string").alias("ultima_vez_visto_por"),
    F.col("fecha_ejecucion_dt").cast("string").alias("fecha_ejecucion_dt"),
    F.col("pais_cd").cast("string").alias("pais_cd")
)

# COMMAND ----------
list_instalacion_fallida = [
    "Unverified install location", 
    "No install location", 
    "No location", 
    "No current location"
]

agg_7d_columns_to_add = {
    "promedio_horas_apagado_ultimos_7_dias_val": F.when(
        F.col("horas_encendido_val").isNull(), None
    ).when((F.col("horas_encendido_val") * -1 + 24) < 0, 0).otherwise((F.col("horas_encendido_val") * -1 + 24)),

    "promedio_apertura_puertas_mensual_val": F.when(
        F.col("apertura_puertas_ultimos_7_dias_qty").isNull(), None
    ).otherwise(F.col("apertura_puertas_ultimos_7_dias_qty") / 7 * 30),

    "porcentaje_venta_en_caliente_val": F.when(
        F.col("porcentaje_bebidas_val").isNull(), None
    ).otherwise(F.col("porcentaje_bebidas_val") / 100),

    "ubicado_a_mas_de_400_mts_bool": F.when(
        F.col("perimetro_de_instalacion_cd").isin(list_instalacion_fallida), False
    ).when(F.col("distancia_desde_instalacion_metros_val") >= 400, True).otherwise(False)
}

# Fechas auxiliares
dt_columns_to_add = {
    "ultima_lectura_dt": F.to_date(F.col("ultima_fecha_lectura_txt")),
    "fecha_inicio_mes_dt": F.trunc(F.date_sub(F.lit(fecha_referencia_dt), 1), "Month"),
    "fecha_30_dias_atras_dt": F.date_sub(F.lit(fecha_referencia_dt), 31),
    "fecha_informacion_dt": F.date_sub(F.lit(fecha_referencia_dt), 1),
}

# Agregar columnas temporales
df_wellington_silver = df_wellington_silver.select("*", *[v.alias(k) for k, v in dt_columns_to_add.items()])

# COMMAND ----------
# Nuevos agregados que usan fechas
agg_7d_columns_to_add.update({
    "status_leido_este_mes_bool": F.when(
        F.col("fecha_inicio_mes_dt") > F.col("ultima_lectura_dt"), False
    ).otherwise(True),

    "status_leido_ultimos_30_dias_bool": F.when(
        F.col("fecha_30_dias_atras_dt") > F.col("ultima_lectura_dt"), False
    ).otherwise(True),

    "dias_desde_ultima_lectura_qty": F.datediff(
        F.col("fecha_ejecucion_dt"), F.col("ultima_lectura_dt")
    ),

    "rango_lectura_cd": F.when(
        F.datediff(F.col("fecha_informacion_dt"), F.col("ultima_lectura_dt")) <= 30, "leido_en_rango_30_dias"
    ).when(
        F.datediff(F.col("fecha_informacion_dt"), F.col("ultima_lectura_dt")) <= 60, "leido_rango_30_a_60_dias"
    ).otherwise("no_leido_en_mas_de_60_dias")
})

# Agregar todas las columnas calculadas
df_wellington_silver = df_wellington_silver.select("*", *[v.alias(k) for k, v in agg_7d_columns_to_add.items()])

# COMMAND ----------
lista_exclusion = ["DISTRIBUIDORES", 
                   "Perdido", 
                   "ABI", 
                   "Educativos", 
                   "CADENA", 
                   "Onpremise", 
                   "Post-Mix", 
                   "Rutas"]

list_headers = [
    "activo_fijo_id", 
    "direccion_de_instalacion_txt", 
    "rango_ultima_vez_leido_qty",
    "distancia_desde_instalacion_metros_val", 
    "perimetro_de_instalacion_val", 
    "perimetro_de_instalacion_cd",
    "apertura_puertas_ultimos_7_dias_qty", 
    "porcentaje_bebidas_val", "status_cd", 
    "horas_encendido_val",
    "longitud_de_lectura_val", 
    "latitud_de_lectura_val", 
    "ultima_fecha_lectura_txt", 
    "ultima_lectura_dt",
    "fecha_ejecucion_dt", 
    "fecha_informacion_dt", 
    "dias_desde_ultima_lectura_qty", 
    "fecha_inicio_mes_dt",
    "fecha_30_dias_atras_dt", 
    "promedio_horas_apagado_ultimos_7_dias_val", 
    "promedio_apertura_puertas_mensual_val",
    "porcentaje_venta_en_caliente_val", 
    "ubicado_a_mas_de_400_mts_bool", 
    "status_leido_este_mes_bool",
    "status_leido_ultimos_30_dias_bool", 
    "rango_lectura_cd", "ultima_vez_visto_por", "pais_cd"
]

df_wellington_silver = df_wellington_silver.filter(~F.col("status_cd").isin(lista_exclusion))
df_wellington_silver = df_wellington_silver.select(*list_headers)


# COMMAND ----------
# Solo procesamos países definidos en el diccionario
# Lista para acumular las tablas exitosas
tablas_escritas = []

for pais, usa_carga_manual in country_manual_config.items():
    try:
        pais_df = df_wellington_silver.where(F.col("pais_cd") == pais.upper())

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
# Crear vista final unificada eso me sirve para tener la siguiente task y actualizar movimientos
if tablas_escritas:
    union_query = "\nUNION ALL\n".join(tablas_escritas)
    spark.sql(f"""
        CREATE OR REPLACE VIEW {silver_full_table_name} AS
        {union_query}
    """)
    logger.info(f"✅ Vista {silver_full_table_name} creada con {len(tablas_escritas)} tablas.")
else:
    logger.warning("⚠️ No se creó la vista porque no se escribieron tablas.")