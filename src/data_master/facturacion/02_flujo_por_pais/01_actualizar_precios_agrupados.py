# Databricks notebook source

from datetime import datetime, timedelta

import pyspark.sql.types as T
import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pycoritas.utils.tz import days_to_subtract, get_current_date_str
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
# Seteamos toda la config de parámetros y tablas a utilizar
country_cd = conf.country_cd
days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"
fecha_legacy = "2025-03-15"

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

# Inputs
maestro_materiales_table = conf.silver.tables.maestro_materiales  # no tiene país
historico_precios_legacy_table = f"{conf.silver.tables.historico_precios_legacy}_{country_cd}"  # proviene del anterior maestro fact.
historico_precios_actual_table = f"{conf.silver.tables.engine_prices_historic}_{country_cd}"  # proviene de engine price
paises_sin_maestro_cliente = conf.params.facturacion.paises_sin_maestro_cliente

# Outputs
historico_precios_agrupados_table = (
    conf.silver.tables.historico_precios_agrupados
)  # tiene país en el conf


# COMMAND ----------
# Intenta leer la tabla actual si es que existe, sino, fuerza el full_run
try:
    # Intenta leer la tabla por si no existe
    df_historico_precios_facturacion = DeltaTable.forName(
        spark, historico_precios_agrupados_table
    )
    # Usamos el conector delta directamente, para poder hacer merge después
except AnalysisException:
    print(
        f"La tabla {historico_precios_agrupados_table} no existe. Se forzará un full_run"
    )
    # Con esto garantizamos que se cree más adelante
    full_run = True

# COMMAND ----------
# Empezamos por homologar estructuras
df_precios_legacy = (
    spark.read.table(historico_precios_legacy_table)
    .drop("pais_cd")
    .withColumnRenamed("fecha_pedido_dt", "fecha_precio_dt")
).withColumn("prioridad_val", F.lit(0))

if country_cd.upper() in paises_sin_maestro_cliente:
    empty_schema = T.StructType(
        [
            T.StructField("organizacion_de_ventas_id", T.StringType(), True),
            T.StructField("oficina_de_ventas_id", T.StringType(), True),
            T.StructField("material_id", T.StringType(), True),
            T.StructField("fecha_precio_dt", T.DateType(), True),
            T.StructField("price_val", T.DoubleType(), True),
            T.StructField("units_per_box_val", T.IntegerType(), True),
            T.StructField("prioridad_val", T.IntegerType(), True),
        ]
    )

    df_precios_actual = spark.createDataFrame([], schema=empty_schema)
else:
    df_precios_actual = spark.read.table(historico_precios_actual_table).select(
        F.col("organizacion_de_ventas_id"),
        F.col("oficina_de_ventas_id"),
        F.col("material_id"),
        F.to_date(
            F.date_format(F.col("fecha_actualizacion_dt"), format="yyyy-MM-dd"),
            format="yyyy-MM-dd",
        ).alias("fecha_precio_dt"),
        F.col("price_val"),
        F.col("units_per_box_val"),
        F.lit(1).alias("prioridad_val"),
    )
# Vamos a preparar el DataFrame de precios, según el tipo de ejecución
# Primero necesitamos homogenizar las estructuras de los precios
df_precios_actual = df_precios_actual.withColumn("price_val", F.col("price_val") / 1000)
df_precios_actual = df_precios_actual.withColumn(
    "precio_por_unidad_val", (F.col("price_val") / F.col("units_per_box_val"))
)  # esto no toma en cuenta descuentos, el legacy en teoría sí
df_precios_actual = df_precios_actual.groupBy(
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "material_id",
    "fecha_precio_dt",
    "prioridad_val",
).agg(F.avg(F.col("precio_por_unidad_val")).alias("precio_promedio_val"))

# Ahora sí, vemos si necesito unirlos, si es que es una ejecución histórica, o si se está reprocesando desde una fecha antigua
if (
    (full_run)
    | (min_date_str < fecha_legacy)
    | (country_cd.upper() in paises_sin_maestro_cliente)
):
    df_precios_final = df_precios_actual.unionByName(df_precios_legacy)

else:
    df_precios_final = df_precios_actual

# COMMAND ----------

# Ahora creamos la columna de año que usaremos para tener la agrupación de 1 precio por material por año, organizacion y oficina
df_precios_final = df_precios_final.withColumn(
    "anio_precio_cd", F.year(F.col("fecha_precio_dt")).cast("string")
).withColumn(
    "mes_precio_cd", F.month(F.col("fecha_precio_dt")).cast("string")
)  # Los casteamos como string porque cuando haga join, será un string del otro lado

# Antes de promediar, hacemos una window function para asegurar que no tengamos más de un precio por día
# Si hubiera repetidos, toma el del historico actual (del motor de precios)
priority_window = Window.partitionBy(
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "material_id",
    "fecha_precio_dt",
).orderBy(F.col("prioridad_val").desc())
df_precios_final = df_precios_final.withColumn(
    "row_num", F.row_number().over(priority_window)
)
df_precios_final = df_precios_final.where(F.col("row_num") == 1).drop(
    "row_num", "prioridad_val"
)

# Ahora promediamos los precios por año, organizacion, oficina y material
df_precios_agrupado = df_precios_final.groupBy(
    "anio_precio_cd",
    "mes_precio_cd",
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "material_id",
).agg(F.avg(F.col("precio_promedio_val")).alias("precio_promedio_val"))

# Colorín colorado, este Task se ha acabado.
# Mentira, falta guardar la tabla


# COMMAND ----------
# Ahora guardamos todo y nos vamos a casa

path_core_historico = resolve_full_table_path(historico_precios_agrupados_table)
print(f"Writing {historico_precios_agrupados_table} in {path_core_historico}")
if full_run:
    write_to_datalake(
        df_precios_agrupado,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .clusterBy(
                "organizacion_de_ventas_id",
                "oficina_de_ventas_id",
                "material_id",
            )
        ),
        full_table_name=historico_precios_agrupados_table,
        full_table_path=path_core_historico,
    )
else:
    # hacemos un merge into para actualizar las antiguas (que fueron modificadas) e insertar las nuevas
    df_historico_precios_facturacion.alias("target").merge(
        df_precios_agrupado.alias("source"),
        f"""
        source.anio_precio_cd = target.anio_precio_cd 
        AND source.mes_precio_cd = target.mes_precio_cd 
        AND source.organizacion_de_ventas_id = target.organizacion_de_ventas_id 
        AND source.oficina_de_ventas_id = target.oficina_de_ventas_id 
        AND source.material_id = target.material_id 
        """,
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
