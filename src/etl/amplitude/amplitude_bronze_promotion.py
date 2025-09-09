# Databricks notebook source

# COMMAND ----------
import copy
import pyspark.sql.functions as F
import pyspark.sql.functions as T
from pycoritas.utils.tz import days_to_subtract
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from omegaconf import OmegaConf as oc
from src.project import task_init
from pycolines.core.utils.catalogs import get_current_conf
from src.utils.sanitize_schema import (
    sanitize_dataframe_columns_enhanced,
    sanitize_schema_recursive,
)
from datetime import datetime, timedelta

# COMMAND ----------

# Inicialización
spark, dbutils, conf, docs = task_init()

# Configuración de reprocesamiento
reprocesar = conf.reprocess_amplitud
reprocesar_fecha = conf.reprocess_amplitud_from_date

print(f"Reprocesar: {reprocesar}")
# Determinar fechas a procesar (siempre hasta el día anterior)
end_date = days_to_subtract(1).replace(tzinfo=None)  # Make end_date offset-naive
if reprocesar:
    start_date = datetime.strptime(reprocesar_fecha, "%Y-%m-%d")
    dates_to_process = []
    current = start_date
    while current <= end_date:
        dates_to_process.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)
    print(f"Reprocesando desde {reprocesar_fecha}: {len(dates_to_process)} días")
else:
    dates_to_process = [end_date.strftime("%Y-%m-%d")]
    print(f"Procesamiento incremental: {dates_to_process[0]}")

table_name = f"{conf.bronze_catalog}.amplitude.events"
# COMMAND ----------

# Cargar el esquema original
schema_dict = oc.select(
    get_current_conf().params,
    "amplitude.events.amplitude_events",
    default=None,
)

# Clonar y modificar para evitar colisiones de nombres
patched_schema_dict = copy.deepcopy(schema_dict)

# Buscar y renombrar el segundo "event_time" en event_properties
for field in patched_schema_dict:
    if field["name"] == "event_properties":
        for subfield in field["type"]["fields"]:
            if subfield["name"] == "event_time":
                subfield["name"] = "event_time_nested"  # evitar colisión

# Crear el esquema original
original_schema = T.StructType.fromJson({
    "fields": oc.to_container(patched_schema_dict, resolve=True),
    "type": "struct"
})

# Crear el esquema sanitizado que preserva la estructura
sanitized_schema = sanitize_schema_recursive(original_schema)

print("Esquema original creado")
print(f"Campos en esquema original: {len(original_schema.fields)}")

# COMMAND ----------

# Procesar archivos
all_dataframes = []

for date_str in dates_to_process:
    files_path = f"{conf.dls.dls_uri_process}{date_str}/"
    consolidated_filename = f"amplitude_events_{date_str}.json"
    consolidated_file_path = f"{files_path}{consolidated_filename}"

    try:
        # Verificar que el archivo consolidado existe
        dbutils.fs.ls(consolidated_file_path)

        # Leer datos como JSON Lines con el esquema original
        df_raw = spark.read.schema(original_schema).json(consolidated_file_path)

        # Limpiar columnas duplicadas si existen
        column_names = df_raw.columns
        duplicate_columns = [col for col in set(column_names) if column_names.count(col) > 1]

        if duplicate_columns:
            seen_columns = set()
            columns_to_select = []
            for col in df_raw.columns:
                if col not in seen_columns:
                    columns_to_select.append(col)
                    seen_columns.add(col)
            df_raw = df_raw.select(*columns_to_select)

        # Agregar campos de control
        df_day = df_raw.withColumn("processing_date", F.lit(date_str)).withColumn("ingestion_timestamp",
                                                                                  F.current_timestamp())

        all_dataframes.append(df_day)

    except Exception as e:
        print(f"Archivo no encontrado para {date_str}: {e}")

# Combinar todos los DataFrames
if all_dataframes:
    df_bronze = all_dataframes[0]
    for df in all_dataframes[1:]:
        df_bronze = df_bronze.union(df)
else:
    raise Exception("No se encontraron archivos para procesar")

print(f"Registros leídos: {df_bronze.count()}")

# COMMAND ----------

# Aplicar sanitización mejorada que preserva las estructuras anidadas
print("Aplicando sanitización mejorada que preserva estructuras anidadas...")
df_bronze_sanitized = sanitize_dataframe_columns_enhanced(df_bronze, preserve_nested_structure=True)

# Verificar que no perdimos campos
original_columns = df_bronze.columns
sanitized_columns = df_bronze_sanitized.columns

print(f"Columnas originales: {len(original_columns)}")
print(f"Columnas sanitizadas: {len(sanitized_columns)}")

# Log de cambios realizados
changes_made = []
for orig_field, san_field in zip(df_bronze.schema.fields, df_bronze_sanitized.schema.fields):
    if orig_field.name != san_field.name:
        changes_made.append(f"'{orig_field.name}' -> '{san_field.name}'")

    # Verificar cambios en campos anidados
    if hasattr(orig_field.dataType, 'fields') and hasattr(san_field.dataType, 'fields'):
        for orig_nested, san_nested in zip(orig_field.dataType.fields, san_field.dataType.fields):
            if orig_nested.name != san_nested.name:
                changes_made.append(f"'{orig_field.name}.{orig_nested.name}' -> '{san_field.name}.{san_nested.name}'")

if changes_made:
    print(f"Cambios realizados en nombres de campos ({len(changes_made)}):")
    for change in changes_made[:20]:  # Mostrar primeros 20 cambios
        print(f"  {change}")
    if len(changes_made) > 20:
        print(f"  ... y {len(changes_made) - 20} más")
else:
    print("No se requirieron cambios en nombres de campos")

# Verificar que los tipos de datos se mantuvieron
print("\nVerificación de tipos de datos preservados:")
for field_name in ['event_properties', 'user_properties', 'data']:
    if field_name in [f.name for f in df_bronze_sanitized.schema.fields]:
        field_type = next((f.dataType for f in df_bronze_sanitized.schema.fields if f.name == field_name), None)
        print(f"  {field_name}: {type(field_type).__name__}")

df_bronze = df_bronze_sanitized
print(f"Registros a escribir: {df_bronze.count()}")

# COMMAND ----------

# Escribir a bronze
write_to_datalake(
    df_bronze.repartition(F.col("country")),
    DataFrameWriterPlaceholder()
    .mode("overwrite" if reprocesar else "append")
    .format("delta")
    .option("overwriteSchema", "true")
    .option("delta.autoOptimize.optimizeWrite", "true")
    .clusterBy("country", "amplitude_event_type", "device_type"),
    full_table_name=table_name,
    full_table_path=resolve_full_table_path(table_name)
)

# Optimizar tabla
spark.sql(f"OPTIMIZE {table_name}")

print(f"Datos escritos y optimizados en {table_name}")