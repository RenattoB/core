# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------

import os

import pyspark.sql.types as T
import pyspark.sql.functions as F
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.pyspark import latest_by_partition
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
country_cd = conf.country_cd

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
SILVER_TABLE_ACTIVE_ROUTES = conf.silver.tables.active_routes

y0638_table = f"{BRONZE_CATALOG}.sap_integration.y0638_{country_cd}"
dsd_vc_vph_table = f"{BRONZE_CATALOG}.sap_integration.dsd_vc_vph_{country_cd}"
knvv_table = f"{BRONZE_CATALOG}.sap_integration.knvv"
tvkbt_table = f"{BRONZE_CATALOG}.sap_integration.tvkbt"
kna1_table = f"{BRONZE_CATALOG}.sap_integration.kna1"
tvgrt_table = f"{BRONZE_CATALOG}.sap_integration.tvgrt"
tvko_table = f"{BRONZE_CATALOG}.sap_integration.tvko"
t001_table = f"{BRONZE_CATALOG}.sap_integration.t001"
# COMMAND ----------
active_routes_df = (
    spark.read.table(y0638_table)
    .select(
        F.col("ROUTE").alias("ruta_id"),
        F.col("INTPIPO").alias("intpipo_flag"),
        F.col("MC1").alias("ruta_mc1_flag"),
        F.col("ACCYALO").alias("ruta_yalo_flag"),
        F.col("CAPULLOPV").alias("ruta_capullo_flag"),
    )
    .distinct()
    .filter(F.col("INACT") != "X")
)

routes_drivers_df = (
    spark.read.table(dsd_vc_vph_table)
    .select(
        F.col("route").alias("ruta_id"),
        F.col("driver1").alias("conductor_id"),
        F.col("dist_channel").alias("canal_de_ventas_txt"),
        F.col("division").alias("sector_de_ventas_txt"),
    )
    .distinct()
)

drivers_org_df = (
    spark.read.table(knvv_table)
    .select(
        F.col("vkorg").alias("organizacion_de_ventas_id"),
        F.col("vkbur").alias("oficina_de_ventas_id"),
        F.col("vkgrp").alias("ruta_supervisor_id"),
        F.col("kunnr").alias("conductor_id"),
        F.col("fecha_ejecucion"),
    )
    .distinct()
)

oficina_ventas_df = (
    spark.read.table(tvkbt_table)
    .filter(F.col("spras") == "S")
    .select(
        F.col("vkbur").alias("oficina_de_ventas_id"),
        F.col("bezei").alias("oficina_de_ventas_txt"),
    )
    .distinct()
)

pais_df = (
    spark.read.table(kna1_table)
    .filter(
        (F.col("LAND1") == country_cd.upper())
        & (F.col("loevm") == "")  # Exclude registers with deletion flag true
    )
    .select(
        F.col("kunnr").alias("conductor_id"),
        F.col("land1").alias("pais_cd"),
    )
    .distinct()
)

supervisor_df = (
    spark.read.table(tvgrt_table)
    .filter("SPRAS == 'S'")
    .select(
        F.col("vkgrp").alias("ruta_supervisor_id"),
        F.col("bezei").alias("ruta_supervisor_txt"),
    )
    .distinct()
)

tvko_df = spark.read.table(tvko_table).select(
    F.col("VKORG").alias("organizacion_de_ventas_id"),
    F.col("BUKRS").alias("sociedad_de_ventas_id"),
)

# this table is pretty small, it doesn't require us to separate it by country
# by any means.
t001_df = (
    spark.read.table(t001_table)
    .filter(F.col("LAND1") == country_cd.upper())
    .select(
        F.col("BUKRS").alias("sociedad_de_ventas_id"),
    )
)
# COMMAND ----------

drivers_org_df = latest_by_partition(
    drivers_org_df,
    filter="fecha_ejecucion",
    partition="conductor_id",
    drop_filter=True,
)

drivers_oficina_df = (
    drivers_org_df.join(oficina_ventas_df, on="oficina_de_ventas_id", how="inner")
    .select(
        "organizacion_de_ventas_id",
        "oficina_de_ventas_id",
        "oficina_de_ventas_txt",
        "ruta_supervisor_id",
        "conductor_id",
    )
    .distinct()
)

organizacion_df = (
    routes_drivers_df.join(drivers_oficina_df, on="conductor_id", how="inner")
    .join(supervisor_df, on="ruta_supervisor_id", how="inner")
    .join(pais_df, on="conductor_id", how="inner")
    .select(
        "ruta_id",
        "organizacion_de_ventas_id",
        "oficina_de_ventas_id",
        "oficina_de_ventas_txt",
        "pais_cd",
        "ruta_supervisor_id",
        "ruta_supervisor_txt",
        "conductor_id",
        "canal_de_ventas_txt",
        "sector_de_ventas_txt",
    )
    .distinct()
)

sociedad_ventas_df = tvko_df.join(
    t001_df, on="sociedad_de_ventas_id", how="inner"
).distinct()

active_routes_df = (
    active_routes_df.join(organizacion_df, on="ruta_id", how="left")
    .join(
        sociedad_ventas_df,
        on="organizacion_de_ventas_id",
        how="left",
    )
    .distinct()
)

# COMMAND ----------
path_active_routes = resolve_full_table_path(SILVER_TABLE_ACTIVE_ROUTES)
print(f"Persisting {SILVER_TABLE_ACTIVE_ROUTES} on {path_active_routes}")

write_to_datalake(
    active_routes_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("organizacion_de_ventas_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=SILVER_TABLE_ACTIVE_ROUTES,
    full_table_path=path_active_routes,
    retention_days=7,
)
