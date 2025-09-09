# Databricks notebook source

# COMMAND ----------

from pycoritas.utils.tz import days_to_subtract
from src.project import task_init

# COMMAND ----------

# Inicialización
spark, dbutils, conf, docs = task_init()
date_str = days_to_subtract(1).strftime("%Y-%m-%d")
print(f"Procesando archivos Amplitude: {date_str}")

# COMMAND ----------

# Buscar archivos con patrón horario: 690988_YYYY-MM-DD_HH#0.json.gz
source_path = conf.dls.dls_uri_amplitude
dest_path = f"{conf.dls.dls_uri_process}{date_str}/"

file_list = dbutils.fs.ls(source_path)

# Buscar archivos horarios del día
matching_files = []
for f in file_list:
    if f.name.startswith(f"690988_{date_str}_") and f.name.endswith(".json.gz"):
        filename_parts = f.name.replace(".json.gz", "").split("_")
        if len(filename_parts) >= 3:
            hour_part = filename_parts[2]
            if "#" in hour_part:
                try:
                    hour = int(hour_part.split("#")[0])
                    if 0 <= hour <= 23:
                        matching_files.append(f.path)
                except ValueError:
                    continue

print(f"Encontrados {len(matching_files)} archivos horarios")

# Procesar archivos y combinarlos
if matching_files:
    all_dfs = []
    total_records = 0
    for file_path in sorted(matching_files):
        df = spark.read.option("compression", "gzip").text(file_path)
        record_count = df.count()
        total_records += record_count
        all_dfs.append(df)
        filename = file_path.split("/")[-1]
        print(f"Leído: {filename} - {record_count} registros")

    print(f"Total de registros a consolidar: {total_records}")

    # Combinar DataFrames
    combined_df = all_dfs[0]
    for df in all_dfs[1:]:
        combined_df = combined_df.union(df)

    final_record_count = combined_df.count()
    print(f"Registros en DataFrame consolidado: {final_record_count}")

    # Escribir archivo consolidado
    consolidated_filename = f"amplitude_events_{date_str}.json"
    output_path = f"{dest_path}{consolidated_filename}"
    combined_df.coalesce(1).write.mode("overwrite").text(output_path)

    print(f"Creado archivo consolidado: {consolidated_filename}")
else:
    print("No se encontraron archivos para procesar")

# COMMAND ----------
