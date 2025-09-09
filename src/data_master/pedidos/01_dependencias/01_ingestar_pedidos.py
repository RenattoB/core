# Databricks notebook source

# COMMAND ----------
from datetime import datetime, timedelta

import pyspark.sql.functions as F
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
it_pedidos_ecc = conf.external_integrations.pedidos_ecc  # input
it_pedidos_hana = conf.external_integrations.pedidos_hana  # input
pedidos_integrado = conf.silver.tables.pedidos_integrado  # output

# Seteamos parametros
sociedades_activas = conf.params.facturacion.sociedades_activas
paises_activos = conf.params.facturacion.paises_activos
days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"

if conf.facturacion_min_date_str:
    min_date_str = datetime.strptime(conf.facturacion_min_date_str, date_format)  # fecha enviada en el parametro
    # le restamos 30 días porque las facturas se pueden modificar
    min_date_str = min_date_str - timedelta(days=30)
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
# ROCANCEL == 0 significa que es el pedido vigente

pedidos_hana_df = renamer(
    spark.read.table(it_pedidos_hana).where(F.col("ROCANCEL") == "0"),
    "pedidos",
    keep_not_founds=False,
).withColumn("fuente_cd", F.lit("SAP_S4HANA"))

pedidos_ecc_df = renamer(
    spark.read.table(it_pedidos_ecc).where(F.col("ROCANCEL") == "0"),
    "pedidos",
    keep_not_founds=False,
).withColumn("fuente_cd", F.lit("SAP_ECC"))

# Las fechas ya vienen de la fuente en tipo de dato de fecha, así que no se necesita castearlas
if not full_run:
    pedidos_ecc_df = pedidos_ecc_df.where(
        (F.col("fecha_modificacion_dt") >= min_date_str)
        | (F.col("fecha_creacion_dt") >= min_date_str)
    )
    pedidos_hana_df = pedidos_hana_df.where(
        (F.col("fecha_modificacion_dt") >= min_date_str)
        | (F.col("fecha_creacion_dt") >= min_date_str)
    )


pedidos_ecc_df = pedidos_ecc_df.withColumn("prioridad_val", F.lit(0))
pedidos_hana_df = pedidos_hana_df.withColumn("prioridad_val", F.lit(1))

# Unificamos los dataframes ya filtrados
pedidos_df = pedidos_ecc_df.unionByName(pedidos_hana_df)

# Ahora tomamos lo que es de Hana cuando la factura existe en ambos lados
# Por último, hacemos una window function para asegurar que no tengamos más de un precio por día
priority_window = Window.partitionBy(
    "organizacion_de_ventas_id", "oficina_de_ventas_id", "pedido_id"
).orderBy(F.col("prioridad_val").desc())
pedidos_valid = pedidos_df.withColumn("row_num", F.row_number().over(priority_window))

pedidos_valid = (
    pedidos_valid.where(F.col("row_num") == 1)
    .drop("row_num", "prioridad_val")
    .select(
        "organizacion_de_ventas_id", "oficina_de_ventas_id", "pedido_id", "fuente_cd"
    )
)
pedidos_df = pedidos_df.join(
    pedidos_valid,
    on=["organizacion_de_ventas_id", "oficina_de_ventas_id", "pedido_id", "fuente_cd"],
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
pedidos_df = pedidos_df.join(countries_df, on="sociedad_de_ventas_id", how="left")


# Filtramos solo los que están habilitados
print(list(sociedades_activas))
print(list(paises_activos))

if sociedades_activas:
    pedidos_df = pedidos_df.where(
        F.col("sociedad_de_ventas_id").isin(list(sociedades_activas))
    )
# En teoría esto no debería ser necesario, pero como lo particionamos por país, mejor asegurar
if paises_activos:
    pedidos_df = pedidos_df.where(F.col("pais_cd").isin(list(paises_activos)))

# Agregamos la fecha de ejecución para guardar la tabla
pedidos_df = pedidos_df.withColumn("fecha_ejecucion_dt", F.lit(get_current_date_str()))

# COMMAND ----------
# Guardamos la tabla por país para facilitar los joins en el maestro de facturación

for pais in list(paises_activos):
    pedidos_pais = pedidos_df.where(F.col("pais_cd") == str(pais).upper())
    table_name = f"{pedidos_integrado}_{str(pais).lower()}"
    path_core_historico = resolve_full_table_path(table_name)
    print(f"Writing {table_name} in {path_core_historico}")
    write_to_datalake(
        pedidos_pais,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
            # .option("mergeSchema", "true")
            # .option("replaceWhere", f"fecha_ejecucion_dt == '{get_current_date_str()}'")
            # .partitionBy("fecha_ejecucion_dt")
        ),
        full_table_name=table_name,
        full_table_path=path_core_historico,
        retention_days=7,
    )
