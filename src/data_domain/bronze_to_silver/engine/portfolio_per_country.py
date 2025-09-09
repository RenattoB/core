# Databricks notebook source
# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_partition
from pycoritas.utils.tz import get_current_date, get_current_date_str
from src.utils.portolio_engine import apply_portfolio_exclusions

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
RUTAS_ACTIVAS = conf.silver.tables.active_routes
DATA_LAKE_URI = conf.dls.dls_uri
CONF_GRUPO_MATERIAL = conf.bronze.tables.segmentos_creditos
PRODUCTS_TABLE = conf.silver.tables.maestro_materiales
BLOCKED_MATERIAL_COUNTRIES = conf.blocked_material_counties

country_cd = conf.country_cd
y2334_table = f"{BRONZE_CATALOG}.sap_integration.y2334_{country_cd}"
y2330_table = f"{BRONZE_CATALOG}.sap_integration.y2330_{country_cd}"
y2471_table = f"{BRONZE_CATALOG}.sap_integration.y2471_{country_cd}"
y2314_table = f"{BRONZE_CATALOG}.sap_integration.y2314_{country_cd}"
y2292_table = f"{BRONZE_CATALOG}.sap_integration.y2292_{country_cd}"
y0638_table = f"{BRONZE_CATALOG}.sap_integration.y0638_{country_cd}"
zpack_table = f"{BRONZE_CATALOG}.sap_integration.zpack_{country_cd}"
marm_table = f"{BRONZE_CATALOG}.sap_integration.marm"
mkat_table = f"{BRONZE_CATALOG}.sap_integration.makt"
dsd_vc_vph_table = f"{BRONZE_CATALOG}.sap_integration.dsd_vc_vph_{country_cd}"
config_mpt_table = f"{BRONZE_CATALOG}.capullo.config_mpt_{country_cd}"
portfolio_per_country = f"{ conf.silver.tables.portfolio_centralizado}_{country_cd}"
combo_per_country = f"{conf.silver.tables.combo_centralizado}_{country_cd}"

CURRENT_DATE = get_current_date_str("%Y%m%d")

# COMMAND ----------
base_sku_detail_df = (
    spark.table(PRODUCTS_TABLE)
    .select(
        F.col("material_id").alias("sku_id"),
        (
            F.col("material_txt")
            if country_cd.upper() not in conf.en_countries
            else F.coalesce("material_en_txt", "material_txt")
        ).alias("title"),
        F.col("material_marca_txt").alias("brand"),
        F.col("material_categoria_cd").alias("categoryCode"),
        (
            F.col("material_categoria_txt")
            if country_cd.upper() not in conf.en_countries
            else F.coalesce("material_categoria_en_txt", "material_categoria_txt")
        ).alias("categoryName"),
    )
    .distinct()
)

client_portfolio = latest_by_partition(
    spark.table(y2334_table)
    .select(
        F.col("IDPROCESO").alias("id_proceso"),
        F.col("FECHADATA").alias("fecha_data"),
        F.col("CODIGOCLIE").alias("cliente_id"),
        F.col("GRUPOPROD").alias("portafolio_id"),
        F.substring("IDPROCESO", 3, 6).alias("ruta_id"),
    )
    .distinct(),
    filter="fecha_data",
    partition="cliente_id",
    drop_filter=False,
)

material_portfolio_route = (
    spark.table(y2330_table)
    .filter(F.col("FECHADATA") == CURRENT_DATE)
    .select(
        F.col("IDPROCESO").alias("id_proceso"),
        F.col("CODIGO").alias("sku_id"),
        F.col("UNIDADESXP").cast("int").alias("unidades_caja"),
        F.col("MATKL").alias("grupo_art"),
        F.col("KONDM").alias("grupo_mat"),
    )
    .distinct()
)

# COMMAND ----------

material_portfolio = (
    spark.table(y2471_table)
    .filter(F.col("DATE") == CURRENT_DATE)
    .select(
        F.col("IDPROCESO").alias("id_proceso"),
        F.col("GRUPO").alias("portafolio_id"),
        F.col("ARTICULO").alias("sku_id"),
        F.col("fecha"),
    )
    .distinct()
)

material_list_total = material_portfolio_route.join(
    material_portfolio, on=["id_proceso", "sku_id"], how="inner"
)

# COMMAND ----------

portfolio_yalo = (
    spark.table(y2314_table)
    .select(
        F.col("VKORG"),
        F.col("VKBUR").alias("oficina_id"),
        F.col("MATNR").alias("sku_id"),
        F.col("AUART").alias("auart"),
        F.col("UMREZ").alias("unidades_minimas"),
        F.col("MEINH").alias("meinh"),
        F.col("UMREZC").alias("mrezc"),
        F.col("UMREN").alias("umren"),
    )
    .distinct()
)

visit_plans = (
    spark.table(f"{dsd_vc_vph_table}")
    .select(
        F.col("route").alias("ruta_id"),
        F.col("sales_org").alias("organizacion_de_ventas"),
    )
    .distinct()
)

# Se suma la lectura de fivetran para obtener el segmento_credito
credit_segment = (
    spark.read.table(CONF_GRUPO_MATERIAL)
    .select(
        F.col("organizacion_de_ventas"),
        F.col("grupo_material").alias("grupo_mat"),
        F.col("segmento_credito"),
    )
    .distinct()
)

# se sustituyo la tabla y0638 por rutas_activas
total_routes_preventa = (
    spark.read.table(RUTAS_ACTIVAS)
    .select(
        F.upper(F.col("pais_cd")).alias("pais_cd"),
        F.col("oficina_de_ventas_id").alias("oficina_id"),
        F.col("ruta_id"),
    )
    .where(F.col("pais_cd").isNotNull())
    .distinct()
)

data_basic_material = (
    spark.read.table(y2292_table)
    .select(
        F.col("vkbur").alias("oficina"),
        F.col("ROUTEYALO").alias("route_yalo"),
        F.col("ROUTEYALO").alias("ruta_id"),
    )
    .distinct()
)


material_combo_df = (
    spark.read.table(f"{zpack_table}")
    .select(
        F.col("VKORG").alias("organizacion_de_ventas"),
        F.col("MATPRINC").alias("sku_id"),
        F.col("MATEQUIV").alias("sku_componente_id"),
        F.col("QTYPRINC").alias("cantidad_componente"),
    )
    .distinct()
)

material_units_only_boxes_df = (
    spark.read.table(f"{marm_table}")
    .filter(F.col("MEINH") == "CS")
    .select(
        F.col("MATNR").alias("sku_id"),
        F.col("UMREZ").cast("int").alias("unidades_caja_from_marm"),
    )
    .distinct()
)

material_combo_title_df = (
    spark.read.table(mkat_table)
    .select(
        F.col("MATNR").alias("sku_componente_id"),
        F.col("MAKTX").alias("title_componente"),
    )
    .where(F.col("SPRAS") == "S")
    .distinct()
)


material_combo_unique = material_combo_df.select(
    "organizacion_de_ventas", "sku_id", F.lit(1).alias("combo_flag")
).distinct()

routes_b2c = (
    spark.read.table(f"{y0638_table}")
    .select(F.col("ROUTE").alias("ruta_id"), F.lit(1).alias("b2c"))
    .where((F.col("VKBUR") == "GS95") & (F.col("INACT") != "X"))
    .distinct()
)

material_tipo_venta_pais = (
    spark.read.table(f"{config_mpt_table}")
    .select(
        F.col("pais_cd"),
        F.col("oficina_cd").alias("oficina_id"),
        F.col("grupo_articulo_cd").alias("grupo_art"),
        F.col("configuracion"),
    )
    .distinct()
)

# COMMAND ----------

client_portfolio_material = (
    client_portfolio.join(
        material_list_total,
        on=["id_proceso", "portafolio_id"],
    )
    .join(
        total_routes_preventa,
        on=["ruta_id"],
    )
    .join(routes_b2c, on=["ruta_id"], how="left")
    .join(data_basic_material, on=["ruta_id"], how="left")
    .join(portfolio_yalo, on=["sku_id", "oficina_id"], how="left")
    .join(visit_plans, on=["ruta_id"], how="left")
    .join(credit_segment, on=["grupo_mat", "organizacion_de_ventas"], how="left")
    .join(
        base_sku_detail_df,
        on=["sku_id"],
    )
    .join(material_combo_unique, ["organizacion_de_ventas", "sku_id"], "left")
    .withColumn("combo", F.col("combo_flag").isNotNull())
)
# COMMAND ----------
if country_cd.upper() in BLOCKED_MATERIAL_COUNTRIES:
    client_portfolio_material = apply_portfolio_exclusions(
        client_portfolio_material, dsd_vc_vph_table
    )
else:
    client_portfolio_material = client_portfolio_material.withColumn(
        "exclusion_flag", F.lit(False)
    )
# COMMAND ----------

# Estandarizar los valores de configuración de tipo_venta
material_tipo_venta_pais_std = material_tipo_venta_pais.withColumn(
    "tipo_venta_std",
    F.when(
        F.upper(F.trim(F.col("configuracion"))).isin(
            ["ONLY_BOXES", "FULL_BOXES", "UNRESTRICTED"]
        ),
        F.upper(F.trim(F.col("configuracion"))),
    ).otherwise("UNRESTRICTED"),
).select(
    F.col("pais_cd").alias("config_pais_cd"),
    F.col("oficina_id").alias("config_oficina_id"),
    F.col("grupo_art").alias("config_grupo_art"),
    F.col("tipo_venta_std").alias("tipo_venta"),
    # Columna de prioridad - nivel oficina (1) tiene prioridad sobre nivel país (2)
    F.when(F.col("oficina_id").isNotNull(), 1).otherwise(2).alias("priority"),
)

# Join con la condicion de restriccion de venta
client_portfolio_material_restrictions = (
    client_portfolio_material.alias("cpm")
    .join(
        material_tipo_venta_pais_std.alias("config"),
        (F.col("cpm.pais_cd") == F.col("config.config_pais_cd"))
        & (F.col("cpm.grupo_art") == F.col("config.config_grupo_art"))
        & (
            F.col("config.config_oficina_id").isNull()
            | (F.col("cpm.oficina_id") == F.col("config.config_oficina_id"))
        ),
        "left",
    )
    .withColumn(
        "tipo_venta",
        F.coalesce(
            # Primero intentar obtener configuración a nivel oficina
            F.first("tipo_venta", True).over(
                Window.partitionBy(
                    F.col("cpm.pais_cd"),
                    F.col("cpm.oficina_id"),
                    F.col("cpm.grupo_art"),
                ).orderBy("priority")
            ),
            # Por defecto UNRESTRICTED si no existe configuración
            F.lit("UNRESTRICTED"),
        ),
    )
    .drop("config_pais_cd", "config_oficina_id", "config_grupo_art", "priority")
)

client_portfolio_material_silver = client_portfolio_material_restrictions.select(
    F.col("pais_cd"),
    F.col("organizacion_de_ventas"),
    F.col("oficina_id"),
    F.col("ruta_id"),
    F.col("cliente_id"),
    F.col("sku_id"),
    F.col("title"),
    F.col("brand"),
    F.col("categoryCode"),
    F.col("categoryName"),
    F.col("segmento_credito"),
    F.col("portafolio_id"),
    F.col("grupo_art"),
    F.col("grupo_mat"),
    F.col("unidades_caja"),
    F.col("unidades_minimas"),
    F.when(F.col("route_yalo") != "", "B2B").otherwise("PV").alias("canal"),
    F.when(F.col("B2C") == 1, "b2c").otherwise("b2b").alias("source_cd"),
    F.to_timestamp(F.lit(get_current_date())).alias("createdDate"),
    F.col("unidades_caja").cast("int").alias("unidad_caja"),
    F.col("combo"),
    F.col("tipo_venta"),
    F.col("exclusion_flag"),
)

# COMMAND ----------

client_portfolio_material_silver = (
    client_portfolio_material_silver.join(
        material_units_only_boxes_df, "sku_id", "left"
    )
    .withColumn(
        "unidades_caja_updated",
        F.when(
            F.col("tipo_venta") == "ONLY_BOXES", F.col("unidades_caja_from_marm")
        ).otherwise(F.col("unidades_caja")),
    )
    .drop("unidades_caja", "unidad_caja")
    .select(
        "*",
        F.col("unidades_caja_updated").alias("unidades_caja"),
        F.col("unidades_caja_updated").cast("int").alias("unidad_caja"),
    )
    .drop("unidades_caja_updated", "unidades_caja_from_marm")
)

# Ordenamiento de columnas
ordered_columns = [
    "pais_cd",
    "organizacion_de_ventas",
    "oficina_id",
    "ruta_id",
    "cliente_id",
    "sku_id",
    "title",
    "brand",
    "categoryName",
    "categoryCode",
    "segmento_credito",
    "portafolio_id",
    "grupo_art",
    "grupo_mat",
    "unidades_caja",
    "unidades_minimas",
    "canal",
    "source_cd",
    "createdDate",
    "unidad_caja",
    "combo",
    "tipo_venta",
    "exclusion_flag",
]

client_portfolio_material_silver = client_portfolio_material_silver.select(
    *ordered_columns
)

# COMMAND ----------

write_to_datalake(
    client_portfolio_material_silver,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("oficina_id", "ruta_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=portfolio_per_country,
    full_table_path=resolve_full_table_path(portfolio_per_country),
    retention_days=7,
)

# COMMAND ----------

# Write combos
silver_combo_material_df = (
    client_portfolio_material.filter(F.col("combo"))
    .join(material_combo_df, ["organizacion_de_ventas", "sku_id"])
    .join(material_combo_title_df, ["sku_componente_id"])
    .select(
        F.col("pais_cd"),
        F.col("organizacion_de_ventas"),
        F.col("oficina_id"),
        F.col("ruta_id"),
        F.col("cliente_id"),
        F.col("sku_id"),
        F.col("sku_componente_id"),
        F.col("title_componente"),
        F.col("cantidad_componente"),
        F.col("exclusion_flag"),
        F.to_timestamp(F.lit(get_current_date())).alias("createdDate"),
    )
)

write_to_datalake(
    silver_combo_material_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("oficina_id", "ruta_id")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=combo_per_country,
    full_table_path=resolve_full_table_path(combo_per_country),
    retention_days=7,
)
