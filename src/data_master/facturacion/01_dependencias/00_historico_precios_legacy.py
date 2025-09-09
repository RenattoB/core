# Databricks notebook source


# COMMAND ----------
import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
DATA_LAKE_URI = conf.dls.dls_uri
MAESTRO_FACTURACION_LEGACY = conf.commercial.tables.master_invoices
HISTORICO_PRECIOS_LEGACY = conf.silver.tables.historico_precios_legacy
paises_sin_maestro_cliente = conf.params.facturacion.paises_sin_maestro_cliente
BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)

sociedades_activas = conf.params.facturacion.sociedades_activas
paises_activos = conf.params.facturacion.paises_activos

if conf.facturacion_full_run:
    full_run = True
    min_date_str = "2000-01-01"
else:
    full_run = False

# Aborta el notebook si no tiene el parámetro
if full_run == False:
    dbutils.notebook.exit(
        f"Param full_run vacío. No se regenerará el histórico de precios"
    )

# COMMAND ----------
# Leemos las columnas que nos interesan del maestro de facturación explosionado

maestro_facturacion_df = spark.table(f"{MAESTRO_FACTURACION_LEGACY}").select(
    F.col("pais_cd"),
    F.col("organizacion_de_ventas_id"),
    F.col("oficina_de_ventas_id"),
    F.col("fecha_pedido_dt"),
    F.col("material_id"),
    F.col("facturacion_neta_sin_impuesto_val"),
    F.col("facturacion_neta_con_impuesto_val"),
    F.col("unidades_qty"),
    F.col("rechazado_cd"),
)


# COMMAND ----------
# Hacemos filtros adicionales para quedarnos solo con facturas válidas y entregadas

facturacion_filtrada_df = (
    maestro_facturacion_df.where(F.col("rechazado_cd") == 0)  # facturas sin rechazo
    .where(
        F.col("facturacion_neta_sin_impuesto_val") > 0
    )  # que el monto facturado no sea negativo
    .where(
        (F.col("pais_cd").isin(list(paises_sin_maestro_cliente)))
        | (F.col("facturacion_neta_con_impuesto_val") > 0)
    )
    .where(
        F.col("unidades_qty") > 0
    )  # que las unidades sean mayor a 0 para no dividir entre 0
)

# COMMAND ----------
# Hacemos los cálculos para el histórico de precios

# Primero el precio por unidad
historico_precios_df = facturacion_filtrada_df.withColumn(
    "precio_por_unidad_val",
    F.col("facturacion_neta_sin_impuesto_val") / F.col("unidades_qty"),
)

# Luego el promedio del precio por fecha, oficina y material
historico_precios_df = historico_precios_df.groupBy(
    "pais_cd",
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "fecha_pedido_dt",
    "material_id",
).agg(F.avg("precio_por_unidad_val").alias("precio_promedio_val"))


# COMMAND ----------
# Guardamos la tabla por país para facilitar los joins en el maestro de facturación
# Usamos ClusterBy, que debería ser superior a usar particiones normales

for pais in list(paises_activos):
    precios_pais = historico_precios_df.where(F.col("pais_cd") == pais.upper())
    table_name = f"{HISTORICO_PRECIOS_LEGACY}_{str(pais).lower()}"
    path_core_historico = resolve_full_table_path(table_name)
    print(f"Writing {table_name} in {path_core_historico}")

    # Nota: si se cambian las llaves del cluster, se debe correr un alter table:
    # display(
    #    spark.sql(
    #        f"ALTER TABLE {table_name} CLUSTER BY (organizacion_de_ventas_id, oficina_de_ventas_id, material_id)"
    #    )
    # )

    write_to_datalake(
        precios_pais,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("mergeSchema", "true")
            .clusterBy(
                "organizacion_de_ventas_id",
                "oficina_de_ventas_id",
                "material_id",
            )
        ),
        full_table_name=table_name,
        full_table_path=path_core_historico,
    )

    # Corremos un optimize para que haga efecto el clustering
    display(spark.sql(f"OPTIMIZE {table_name}"))
