# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------
"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import logging
import pyspark.sql.functions as F

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.pyspark import latest_by_str, latest_by_partition
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.project import task_init

log = logging.getLogger(__name__)

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
RUTAS_ACTIVAS = conf.silver.tables.active_routes

country_cd = conf.country_cd
y2329_table = f"{BRONZE_CATALOG}.sap_integration.y2329_{country_cd}"
y2203_table = f"{BRONZE_CATALOG}.sap_integration.y2203_{country_cd}"
bonus_discounts_per_country = f"{conf.silver.tables.bonus_discounts}_{country_cd}"

# COMMAND ----------
active_routes = (
    spark.table(RUTAS_ACTIVAS)
    .select("pais_cd", "ruta_id")
    .filter(F.col("pais_cd").isNotNull())
    .distinct()
)


client_route = latest_by_partition(
    spark.table(y2329_table)
    .select(
        F.substring("IDPROCESO", 3, 6).alias("ruta_id"),
        F.col("FECHADATA").alias("fecha_data"),
        F.col("CODIGO").alias("cliente_id"),
    )
    .distinct(),
    filter="fecha_data",
    partition="cliente_id",
    drop_filter=False,
)

bonus_discounts = latest_by_partition(
    spark.table(y2203_table).select(
        F.col("CLIENTE").alias("cliente_id"),
        F.col("POSNR").alias("posicion_id"),
        F.col("IDPROCESO").alias("promocion_id"),
        F.col("FECHA").alias("fecha"),
        F.to_date(F.col("DESDE"), "yyyyMMdd").alias("fecha_inicio"),
        F.to_date(F.col("HASTA"), "yyyyMMdd").alias("fecha_fin"),
        F.col("TIPOPTOMOCION").alias("tipo_promo"),
        F.col("GRUPO").alias("grupo"),
        F.col("ARTICULOBONI").alias("articulo_boni"),
        F.col("CAJASMINIMO").cast("decimal(10,2)").alias("cajas_minimo"),
        F.col("UNIDADESMINIMO").cast("decimal(10,2)").alias("unidades_minimo"),
        F.col("CAJASMAXIMO").cast("decimal(10,2)").alias("cajas_maximo"),
        F.col("UNIDADESMAXIMO").cast("decimal(10,2)").alias("unidades_maximo"),
        F.col("CAJASBONI").cast("decimal(10,2)").alias("cantidad_promo"),
        F.col("UNIDADESBONI").cast("decimal(10,2)").alias("unidades_boni"),
        F.col("PORCENTAJE").alias("porcentaje_descu"),
        F.col("CANAL").alias("motivo"),
        F.col("MC1").alias("mc1"),
        F.col("YALO").alias("yalo"),
        F.col("BZIRK").alias("ruta_id"),
    ),
    filter="fecha",
    partition="cliente_id",
    drop_filter=False,
)

# COMMAND ----------

# Transformación de columnas para resultado final BONIS/DESCUENTOS
bonus_discounts = bonus_discounts.select(
    "*",
    F.when((F.col("cajas_minimo") > 0) & (F.col("cajas_maximo") > 0), "CS")
    .otherwise("ST")
    .alias("unidades_tipo"),
    F.when((F.col("cajas_minimo") > 0), F.col("cajas_minimo"))
    .when(
        (F.col("cajas_minimo") == 0) & (F.col("unidades_minimo") > 0),
        F.col("unidades_minimo"),
    )
    .otherwise(F.col("unidades_minimo"))
    .alias("minimo_val"),
    F.when((F.col("cajas_maximo") > 0), F.col("cajas_maximo"))
    .when(
        (F.col("cajas_maximo") == 0) & (F.col("unidades_maximo") > 0),
        F.col("unidades_maximo"),
    )
    .otherwise(F.col("unidades_maximo"))
    .alias("maximo_val"),
)
# COMMAND ----------
df_route_active_client = client_route.join(active_routes, on=["ruta_id"], how="inner")

bonus_discounts = df_route_active_client.join(
    bonus_discounts,
    on=["ruta_id", "cliente_id"],
)

# COMMAND ----------
write_to_datalake(
    bonus_discounts,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd")
    ),
    full_table_name=bonus_discounts_per_country,
    full_table_path=resolve_full_table_path(bonus_discounts_per_country),
    retention_days=7,
)
