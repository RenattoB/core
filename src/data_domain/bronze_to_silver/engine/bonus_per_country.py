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
from pycoritas.utils.tz import get_current_date
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.project import task_init

log = logging.getLogger(__name__)

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
DATA_LAKE_URI = conf.dls.dls_uri
RUTAS_ACTIVAS = conf.silver.tables.active_routes
CURRENT_DATE = get_current_date()

country_cd = conf.country_cd
y2330_table = f"{BRONZE_CATALOG}.sap_integration.y2330_{country_cd}"
y2204_table = f"{BRONZE_CATALOG}.sap_integration.y2204_{country_cd}"
bonus_discounts_per_country = f"{conf.silver.tables.bonus_discounts}_{country_cd}"
bonus_per_country = f"{conf.silver.tables.bonus_centralizado}_{country_cd}"


# COMMAND ----------

# ZIRE price unit conversion
units_per_box = latest_by_str(
    spark.table(y2330_table)
    .select(
        F.col("MATNR").alias("sku"),
        F.col("UNIDADESXP").cast("int").alias("unidades_por_paquete_val"),
        F.col("KONDM").alias("grupo_material_id"),
        F.col("fecha").alias("fecha_dt"),
        F.substring("IDPROCESO", 3, 6).alias("ruta_id"),
    )
    .distinct(),
    col="fecha_dt",
    drop_col=True,
)

units_per_box_sku = units_per_box.select(
    "sku", "unidades_por_paquete_val", "grupo_material_id"
).distinct()

units_per_box_sku_route = units_per_box.select("sku", "ruta_id").distinct()

# COMMAND ----------

bonus_discounts_df = spark.read.table(bonus_discounts_per_country)

bonus_df = bonus_discounts_df.where("tipo_promo == 4").select(
    "*",
    F.lit("BONIFICACIONES").alias("identificador_promo"),
    F.col("articulo_boni").alias("sku_promo"),
    F.when(
        (F.col("mc1") == "X") & (F.col("yalo") == "X"),
        "BONIFICACION_TOTAL",
    )
    .when((F.col("yalo") == "X"), "pepsichat")
    .when((F.col("mc1") == "X"), "Preventa")
    .alias("canal_de_ventas_txt"),
    # Se añaden modificaciones para pepsichat
    F.when((F.col("cantidad_promo") > 0), F.col("cantidad_promo"))
    .when((F.col("unidades_boni") > 0), F.col("unidades_boni"))
    .otherwise(None)
    .alias("new_cantidad_promo"),
    F.when((F.col("cantidad_promo") > 0), "CS")
    .otherwise("ST")
    .alias("tipo_unidades_boni"),
    F.expr(
        """case
           when lead(minimo_val-1) OVER (partition by ruta_id,cliente_id,grupo ORDER BY minimo_val) is not null
           then lead(minimo_val-1) OVER (partition by ruta_id,cliente_id,grupo ORDER BY minimo_val)
           else 99999 end"""
    )
    .cast("double")
    .alias("maximum"),
)

# COMMAND ----------

# Se debe enlistar por material
material_list = latest_by_partition(
    (
        spark.read.table(y2204_table).select(
            F.col("IDPROCESO").alias("idproceso_ml"),
            F.col("KUNNR").alias("cliente_id"),
            F.col("POSNR").alias("posnr_ml"),
            F.col("GRUPO").alias("grupo"),
            F.col("ARTICULO").alias("sku"),
            F.col("TIPOPTOMOCION").alias("tipo_promo"),
            F.col("BZIRK").alias("ruta_id"),
            F.col("fecha"),
        )
    ),
    filter="fecha",
    partition="cliente_id",
    drop_filter=False,
)

# COMMAND ----------

# Join bonus_discounts with material_list on cliente_id, GRUPO, TIPOPTOMOCIO
# Comento la lógica actual pues será reemplazado por 2 df a insertar uno de bonus y uno de discounts
# df_list_material_bonus_discount = bonus_discounts.join(
#     material_list, on=["cliente_id", "tipo_promo", "grupo"]
# )

df_list_material_bonus = bonus_df.join(
    material_list, on=["cliente_id", "tipo_promo", "grupo", "ruta_id"]
)
# adding units per box and material group columns for future usage
df_route_client_list_material_bonus = df_list_material_bonus.join(
    units_per_box_sku,
    on=["sku"],
    how="left",
)


# COMMAND ----------

bonus_discount_columns = [
    "pais_cd",
    "ruta_id",
    "cliente_id",
    "posicion_id",
    "promocion_id",
    "grupo",
    "identificador_promo",
    "fecha_inicio",
    "fecha_fin",
    "unidades_tipo",
    "minimo_val",
    "motivo",
    "canal_de_ventas_txt",
    "sku",
    "unidades_por_paquete_val",
    "grupo_material_id",
]

df_route_client_list_material_bonus = (
    df_route_client_list_material_bonus.select(
        *bonus_discount_columns,
        F.col("sku_promo"),
        F.col("maximo_val").alias("split"),
        F.col("maximum").alias("maximo_val"),
        F.col("new_cantidad_promo").alias("cantidad_promo"),
        F.col("tipo_unidades_boni"),
    )
    .distinct()
    .orderBy("cliente_id")
)

# if a product is found in y2330, it means it has not any restrictions.
# A product can be valid in one route and not in another,
# so sku and ruta_id should be used in JOIN function.

restriction_columns = ["sku", "ruta_id"]

df_route_client_list_material_bonus = df_route_client_list_material_bonus.repartition(
    "sku", "ruta_id"
)

units_per_box_sku_route = units_per_box_sku_route.repartition("sku", "ruta_id")

# Caché del DataFrame
units_per_box_sku_route.cache()

# Unir usando broadcast join
df_route_client_list_material_bonus = df_route_client_list_material_bonus.join(
    F.broadcast(units_per_box_sku_route), on=restriction_columns, how="inner"
)

# Liberar el caché después de su uso
units_per_box_sku_route.unpersist()


# COMMAND ----------
# the following logic makes sure that despite no data whatsoever being generated
# within this whole process, we'll get the data generated from prior days.

write_to_datalake(
    df_route_client_list_material_bonus,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd", "ruta_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=bonus_per_country,
    full_table_path=resolve_full_table_path(bonus_per_country),
    retention_days=7,
)
