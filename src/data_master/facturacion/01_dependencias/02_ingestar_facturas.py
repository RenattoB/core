# Databricks notebook source

# COMMAND ----------
import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.renamer import renamer
from pycoritas.utils.tz import days_to_subtract, get_current_date_str
from pyspark.sql.window import Window

from src.project import task_init

# COMMAND ----------
spark, dbutils, conf, docs = task_init()

# COMMAND ----------
# Seteamos las tablas
bronze_catalog = conf.bronze_catalog
print(bronze_catalog)
it_fact_ecc = conf.external_integrations.fact_ecc  # input
it_fact_hana = conf.external_integrations.fact_hana  # input
facturacion_integrada = conf.silver.tables.facturas_integrado  # output

# Seteamos parametros
sociedades_activas = conf.params.facturacion.sociedades_activas
paises_activos = conf.params.facturacion.paises_activos
days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"

if conf.facturacion_min_date_str:
    min_date_str = conf.facturacion_min_date_str  # fecha enviada en el parametro
elif days_range:
    min_date_str = days_to_subtract(days_range).strftime(date_format)  # ayer
else:
    min_date_str = get_current_date_str()  # hoy, si no hay parametro de days_range

if conf.facturacion_full_run:
    full_run = True
    min_date_str = "2000-01-01"
else:
    full_run = False

print(f"min_date_str: {min_date_str}")
# COMMAND ----------
# this is the basic integration for billings/invoices. Other than renaming
# the pontential fields we require, we want to also add the country such
# that we can filter/partition in the end
# ROCANCEL == 0 significa que es la factura vigente
# PSTYV != X41 significa que estamos eliminando facturas mal creadas (regalías/bonificaciones)

fact_hana_df = renamer(
    (
        spark.read.table(it_fact_hana)
        .where(F.col("ROCANCEL") == "0")
        .where(F.col("PSTYV") != "X41")
    ),
    "facturas",
    keep_not_founds=False,
).withColumn("fuente_cd", F.lit("SAP_S4HANA"))

fact_ecc_df = renamer(
    (
        spark.read.table(it_fact_ecc)
        .where(F.col("ROCANCEL") == "0")
        .where(F.col("PSTYV") != "X41")
    ),
    "facturas",
    keep_not_founds=False,
).withColumn("fuente_cd", F.lit("SAP_ECC"))

# Las fechas ya vienen de la fuente en tipo de dato de fecha, así que no se necesita castearlas
if not full_run:
    fact_hana_df = fact_hana_df.where(
        (F.col("fecha_modificacion_dt") >= min_date_str)
        | (F.col("fecha_creacion_factura_dt") >= min_date_str)
    )
    fact_ecc_df = fact_ecc_df.where(
        (F.col("fecha_modificacion_dt") >= min_date_str)
        | (F.col("fecha_creacion_factura_dt") >= min_date_str)
    )

fact_ecc_df = fact_ecc_df.withColumn("prioridad_val", F.lit(0))
fact_hana_df = fact_hana_df.withColumn("prioridad_val", F.lit(1))

# Unificamos los dataframes ya filtrados
fact_df = fact_ecc_df.unionByName(fact_hana_df)

# Ahora tomamos lo que es de Hana cuando la factura existe en ambos lados
# Por último, hacemos una window function para asegurar que no tengamos más de un precio por día
priority_window = Window.partitionBy(
    "organizacion_de_ventas_id", "oficina_de_ventas_id", "factura_id"
).orderBy(F.col("prioridad_val").desc())
facturas_valid = fact_df.withColumn("row_num", F.row_number().over(priority_window))

facturas_valid = (
    facturas_valid.where(F.col("row_num") == 1)
    .drop("row_num", "prioridad_val")
    .select(
        "organizacion_de_ventas_id", "oficina_de_ventas_id", "factura_id", "fuente_cd"
    )
)
pedidos_df = fact_df.join(
    facturas_valid,
    on=["organizacion_de_ventas_id", "oficina_de_ventas_id", "factura_id", "fuente_cd"],
    how="inner",
)

# COMMAND ----------
# Renombramos la tabla t001 antes de hacer join
countries_df = renamer(
    spark.read.table(f"{bronze_catalog}.sap_integration.t001")
    .select("BUKRS", "LAND1")
    .distinct()
)

# table t001 contains the """correct""" country assignment for every
# valid sociedad de ventas
fact_df = fact_df.join(countries_df, on="sociedad_de_ventas_id", how="left")

# display(fact_df)

# COMMAND ----------

# Filtramos solo los que están habilitados
print(list(sociedades_activas))
print(list(paises_activos))

if sociedades_activas:
    fact_df = fact_df.where(
        F.col("sociedad_de_ventas_id").isin(list(sociedades_activas))
    )
# En teoría esto no debería ser necesario, pero como lo particionamos por país, mejor asegurar
if paises_activos:
    fact_df = fact_df.where(F.col("pais_cd").isin(list(paises_activos)))

fact_df = fact_df.withColumn("fecha_ejecucion_dt", F.lit(get_current_date_str()))


# COMMAND ----------
# Guardamos la tabla, según si es una ejecución completa o no

for pais in list(paises_activos):
    fact_pais = fact_df.where(F.col("pais_cd") == str(pais).upper())
    fact_pais = fact_pais.dropDuplicates()
    table_name = f"{facturacion_integrada}_{str(pais).lower()}"
    path_core_historico = resolve_full_table_path(table_name)
    print(f"Writing {table_name} in {path_core_historico}")
    write_to_datalake(
        fact_pais,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
            # .option("mergeSchema", "true")
            # .option("replaceWhere", f"fecha_ejecucion_dt == '{get_current_date_str()}'")
            # .partitionBy("fecha_ejecucion_dt")
        ),
        full_table_name=table_name,
        full_table_path=path_core_historico,
        retention_days=7,
    )
