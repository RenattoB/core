# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/qapybara.git@core-v0.1
# MAGIC # pip install --upgrade --no-deps --force-reinstall --ignore-installed --no-cache-dir git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

"""Data ingestion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import pyspark.sql.functions as F
import pyspark.sql.types as T
from functools import reduce
from pyspark.sql.dataframe import DataFrame

from src.utils.pricing_engine import (
    generate_ec_taxes,
    generate_gt_taxes,
    generate_sv_taxes,
    generate_pe_taxes,
    generate_ni_taxes,
    generate_hn_taxes,
    generate_pr_taxes,
    generate_jm_taxes,
    add_taxes_extra_logic_ec,
    add_taxes_extra_logic_hn,
    add_taxes_extra_logic_ni,
    add_taxes_extra_logic_pr,
    add_taxes_extra_logic_jm,
    sustitute_pr_prices,
    sustitute_jm_prices,
)

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import (
    latest_by_str,
    latest_by_version,
    latest_by_partition,
)
from pycoritas.utils.tz import get_current_date

from src.project import task_init


# COMMAND ----------
spark, _, conf, docs = task_init()

DATA_LAKE_URI = conf.dls.dls_uri
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
CONF_TAXES = conf.bronze.tables.config_impuestos
SILVER_PRICE_TAX_PR = conf.silver.tables.price_tax_pr
PORTFOLIO_CENTRALIZADO = conf.silver.tables.portfolio_centralizado

country_cd = conf.country_cd
y2330_table = f"{BRONZE_CATALOG}.sap_integration.y2330_{country_cd}"
knvi_table = f"{BRONZE_CATALOG}.sap_integration.knvi_{country_cd}"
mlan_table = f"{BRONZE_CATALOG}.sap_integration.mlan_{country_cd}"
y2400_table = f"{BRONZE_CATALOG}.sap_integration.y2400_{country_cd}"
y2328_table = f"{BRONZE_CATALOG}.sap_integration.y2328_{country_cd}"
y2329_table = f"{BRONZE_CATALOG}.sap_integration.y2329_{country_cd}"

prices_per_country = f"{conf.silver.tables.engine_prices}_{country_cd}"
taxes_per_country = f"{conf.silver.tables.engine_taxes}_{country_cd}"
deprecated_taxes_per_country = (
    f"{conf.silver.tables.engine_taxes}_deprecated_{country_cd}"
)


current_date = get_current_date()

impuestos_flags = [
    "impuesto_1_bool",
    "impuesto_2_bool",
    "impuesto_3_bool",
    "impuesto_4_bool",
]

taxes_spine = [
    "material_id",
    "pais_cd",
    "organizacion_de_ventas_id",
    "cliente_id",
    "ruta_id",
]

columna_base_prices = ["impuesto_cd", "precio_base_val", "fuente_cd"]

country_logic_functions = {
    "HN": add_taxes_extra_logic_hn,
    "NI": add_taxes_extra_logic_ni,
    "PR": add_taxes_extra_logic_pr,
    "EC": add_taxes_extra_logic_ec,
    "JM": add_taxes_extra_logic_jm,
}


def apply_country_specific_logic(
    country_cd: str,
    base_prices_df: DataFrame,
    taxes_df: DataFrame,
    config_taxes_df: DataFrame,
    **kwargs,
) -> DataFrame:
    country_cd = country_cd.upper()
    func = country_logic_functions.get(country_cd)
    if func:
        if country_cd == "NI":
            return func(base_prices_df, config_taxes_df, taxes_df)
        elif country_cd == "HN":
            return func(
                base_prices_df,
                config_taxes,
                taxes_df,
                kwargs["units_per_box_df"],
                kwargs["columnas_originales"],
            )

        elif country_cd == "EC":
            return func(taxes_df)
        elif country_cd == "PR":
            return func(taxes_df)
        elif country_cd == "JM":
            return func(taxes_df)
    else:
        return taxes_df


# COMMAND ----------

prices_engine_df = spark.read.table(prices_per_country)
prices_df = prices_engine_df.select(*taxes_spine).dropDuplicates()

units_per_box = latest_by_str(
    (
        spark.read.table(y2330_table)
        .select(
            F.col("MATNR").alias("material_id"),
            F.col("UNIDADESXP").cast(T.IntegerType()).alias("unidades_por_paquete_val"),
            F.col("KONDM").alias("grupo_material_cd"),
            F.col("fecha").alias("fecha_dt"),
            F.substring(F.col("IDPROCESO"), 3, 6).alias("ruta_id"),
        )
        .distinct()
    ),
    col="fecha_dt",
    drop_col=True,
)

bronze_client_taxes = latest_by_version(full_table_name=knvi_table, partition="KUNNR")

client_taxes = bronze_client_taxes.select(
    F.col("KUNNR").alias("cliente_id"),
    F.col("ALAND").alias("pais_cd"),
    F.col("TATYP").alias("impuesto_id"),
    F.col("TAXKD").alias("clasificacion_fiscal_cd"),
).distinct()

bronze_material_taxes = latest_by_version(
    full_table_name=mlan_table,
    partition="MATNR",
)

material_taxes_df = (
    bronze_material_taxes.select(
        F.col("MATNR").alias("material_id"),
        F.col("ALAND").alias("pais_cd"),
        (F.col("TAXM1").cast("int") != 0).alias("impuesto_1_bool"),
        (F.col("TAXM2").cast("int") != 0).alias("impuesto_2_bool"),
        (F.col("TAXM3").cast("int") != 0).alias("impuesto_3_bool"),
        (F.col("TAXM4").cast("int") != 0).alias("impuesto_4_bool"),
    )
    .distinct()
    .fillna(False, subset=impuestos_flags)
)

base_prices = latest_by_partition(
    spark.read.table(y2400_table)
    .filter(F.col("KBETR") > 0)
    .select(
        F.col("KSCHL").alias("impuesto_cd"),
        F.col("MATNR").alias("material_id"),
        F.col("KBETR").alias("precio_base_val"),
        F.col("FUENTE").alias("fuente_cd"),
        F.col("KMEIN").alias("price_base_unit_cd"),
        F.col("KONDM").alias("grupo_material_cd"),
        F.col("MATKL").alias("grupo_articulo_cd"),
        F.col("LAND1").alias("pais_cd"),
        F.col("KPEIN").alias("unidad_de_medida_val"),
        F.col("fecha"),
    )
    .distinct(),
    filter="fecha",
    partition="material_id",
    drop_filter=True,
)

config_taxes = (
    spark.read.table(f"{BRONZE_CATALOG}.capullo.config_impuestos")
    .select(
        F.col("organización_venta").alias("organizacion_de_ventas_id"),
        F.col("impuesto").alias("impuesto_id"),
        F.col("descripcion_impuesto").alias("impuesto_txt"),
        F.col("valor").cast(T.DoubleType()).alias("impuesto_val"),
        F.col("pais").alias("pais_cd"),
        # El tipo de impuesto puede ser porcentaje o total
        F.col("tipo_imp").alias("tipo_impuesto"),
    )
    .distinct()
)
# COMMAND ----------

# Dataframe que consta en los impuestos relacionados a productos y clientes

taxes_df = (
    prices_df.join(client_taxes, on=["cliente_id", "pais_cd"])
    .join(config_taxes, on=["impuesto_id", "pais_cd", "organizacion_de_ventas_id"])
    .join(material_taxes_df, on=["material_id", "pais_cd"])
)

columnas_originales = taxes_df.columns


# COMMAND ----------
# Add taxes table here

taxes_df = apply_country_specific_logic(
    country_cd,
    base_prices,
    taxes_df,
    config_taxes,
    units_per_box_df=units_per_box,
    columnas_originales=columnas_originales,
)

taxes_df = taxes_df.where(F.col("clasificacion_fiscal_cd") != "0").drop(
    *impuestos_flags
)

display(taxes_df)

# COMMAND ----------

write_to_datalake(
    taxes_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=deprecated_taxes_per_country,
    full_table_path=resolve_full_table_path(deprecated_taxes_per_country),
    retention_days=7,
)


# COMMAND ----------

# country specific sku_client logic
taxes_engine_deprecated_df = spark.read.table(deprecated_taxes_per_country)

tax_functions = {
    "EC": generate_ec_taxes,
    "GT": generate_gt_taxes,
    "SV": generate_sv_taxes,
    "PE": generate_pe_taxes,
    "NI": generate_ni_taxes,
    "HN": generate_hn_taxes,
    "PR": generate_pr_taxes,
    "JM": generate_jm_taxes,
}

if country_cd.upper() == "PR":
    prices_engine_df = sustitute_pr_prices(prices_engine_df)

if country_cd.upper() == "JM":
    prices_engine_df = sustitute_jm_prices(prices_engine_df)

# COMMAND ----------

deprecated_client_taxes = prices_engine_df.select(
    "pais_cd",
    "ruta_id",
    "cliente_id",
    "material_id",
    "price_id",
    "price_val",
).join(
    taxes_engine_deprecated_df,
    ["pais_cd", "cliente_id", "ruta_id", "material_id"],
    "left",
)


taxes_cols_renaming = {
    "tax.taxId": "impuesto_id",
    "tax.rate": "impuesto_val",
    "tax.taxType": "tipo_impuesto",
}

no_txt_taxes = reduce(
    lambda df_x, df_y: df_x.unionByName(df_y),
    [
        tax_func(
            prices_engine_df.filter(F.col("pais_cd") == pais_cd),
            deprecated_client_taxes.filter(F.col("pais_cd") == pais_cd),
        )
        for pais_cd, tax_func in tax_functions.items()
    ],
)
clean_taxes_ids = ["ZIRE", "ZICE"]
modified_taxes_df = (
    no_txt_taxes.select(
        "*",
        F.explode("taxes").alias("tax"),
    )
    .select(
        *taxes_spine,
        *[F.col(c).alias(a) for c, a in taxes_cols_renaming.items()],
    )
    .filter("impuesto_id is not null")
    .withColumn(
        "impuesto_val",
        F.when(
            ~F.col("impuesto_id").isin(clean_taxes_ids),
            F.col("impuesto_val") / 1000,
        ).otherwise(F.col("impuesto_val") * 10),
    )
)

impuesto_txt_spine = [
    "organizacion_de_ventas_id",
    "impuesto_id",
    "pais_cd",
]
modified_taxes_df = modified_taxes_df.join(
    config_taxes.select(
        *impuesto_txt_spine,
        "impuesto_txt",
    ),
    on=impuesto_txt_spine,
    how="left",
)

# "clasificacion_fiscal_cd",
clasificacion_fiscal_cd_spine = [
    "cliente_id",
    "pais_cd",
    "impuesto_id",
]
modified_taxes_df = modified_taxes_df.join(
    client_taxes.select(
        *clasificacion_fiscal_cd_spine,
        "clasificacion_fiscal_cd",
    ).dropDuplicates(),
    on=clasificacion_fiscal_cd_spine,
    how="left",
)

modified_taxes_df = modified_taxes_df.dropDuplicates()

display(modified_taxes_df)

# COMMAND ----------

unmodified_taxes_df = taxes_engine_deprecated_df.filter(
    ~F.col("pais_cd").isin(list(tax_functions.keys()))
)

display(unmodified_taxes_df)

unified_moddded_taxes_df = modified_taxes_df.unionByName(unmodified_taxes_df)

# COMMAND ----------

write_to_datalake(
    unified_moddded_taxes_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("pais_cd")
        .option("partitionOverwriteMode", "dynamic")
    ),
    full_table_name=taxes_per_country,
    full_table_path=resolve_full_table_path(taxes_per_country),
    retention_days=7,
)
