# Databricks notebook source

import os
import pyspark.sql.functions as F

from datetime import timedelta
from pycoritas.utils.tz import get_current_date
from src.project import task_init
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_full_table_path

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
SILVER_TABLE_STRATEGIC_FOCUS = conf.pedido_sugerido_table.recos_focus
SILVER_TABLE_BATTLES_CENTRALIZED = conf.silver.tables.batallas_centralizado
SILVER_TABLE_BATTLES_CENTRALIZED_HISTORIC = conf.silver.tables.batallas_centralizado_historico

pais_cd = conf.country_cd
min_date_str = (get_current_date() - timedelta(days=3)).strftime("%Y-%m-%d")
# COMMAND ----------
strategic_focus_df = spark.read.table(SILVER_TABLE_STRATEGIC_FOCUS).filter(
    (F.col("pais_cd") == pais_cd.upper())
    & (F.col("fecha_ejecucion_dt") >= min_date_str)
)
# COMMAND ----------
max_dt = strategic_focus_df.select(F.max("fecha_ejecucion_dt")).first()[0]

strategic_focus_df = strategic_focus_df.filter(
    F.col("fecha_ejecucion_dt") == max_dt)
# COMMAND ----------
battle_df = strategic_focus_df.select(
    F.col("ruta_id"),
    F.lpad(F.col("cliente_id").cast("string"), 10, "0").alias("cliente_id"),
    F.col("pais_cd"),
    F.col("batalla_txt"),
    F.col("meta_estrategico_val"),
    F.col("alcance_estrategico_val"),
    F.col("priority_portfolio_val"),
    # Transformación de skus_strategic_list a skuGroup
    # 1. from_json: Convierte la cadena JSON en un mapa de string a int
    # 2. map_entries: Convierte el mapa en un array de estructuras (key, value)
    # 3. transform: Aplica una transformación a cada elemento del array
    #    - Crea una nueva estructura con 'sku' (la key del mapa) y 'covered' (true si el valor no es 0)
    F.expr(
        "transform(map_entries(from_json(skus_strategic_list, 'map<string,int>')), "
        + "x -> struct(x.key as sku, cast(x.value != 0 as boolean) as covered))"
    ).alias("skuGroup"),
    (F.col("isFocus") == 1).alias("isFocus"),
    F.col("fecha_ejecucion_dt")
)

write_to_datalake(
    battle_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
    ),
    full_table_name=SILVER_TABLE_BATTLES_CENTRALIZED,
    full_table_path=resolve_full_table_path(SILVER_TABLE_BATTLES_CENTRALIZED),
    retention_days=7,
)

write_to_datalake(
    battle_df,
    (
        DataFrameWriterPlaceholder()
        .mode("append")                      
        .option("overwriteSchema", "true")          # Permitir evolución del esquema
        .partitionBy("fecha_ejecucion_dt")          # Partition by date column
        .option("replaceWhere", f"fecha_ejecucion_dt = '{max_dt}'")
    ),
    full_table_name=SILVER_TABLE_BATTLES_CENTRALIZED_HISTORIC,
    full_table_path=resolve_full_table_path(SILVER_TABLE_BATTLES_CENTRALIZED_HISTORIC),

)