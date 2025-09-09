# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructField, StringType, IntegerType
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# ESCRITURA
mdi_frio_perfecto_historico_table = f"commercial_{conf.env}.cliente_private.mdi_frio_perfecto_historico"

# COMMAND ----------

# crear dataframes vacios para informacion de bases que se importaran de ejecucion diaria y cierre
# crear lista de paises con informacion

campos_tabla = F.StructType(
    [
        StructField("cliente_id", StringType(), True),
        StructField("equipo_cat", StringType(), True),
        StructField("cantidad_equipos", IntegerType(), True),
        StructField("semaforo_0_cd", StringType(), True),
        StructField("periodo_mes_dt", StringType(), True),
    ]
)

base_diaria = spark.createDataFrame(data=[], schema=campos_tabla)
base_cierre = spark.createDataFrame(data=[], schema=campos_tabla)
base_cierre_n = spark.createDataFrame(data=[], schema=campos_tabla)
LISTA_PAISES = ["gt", "ec", "hn", "ni", "sv"]

# COMMAND ----------

# importar el ultimo dia de ejecucion de las tablas con informacion diaria a nivel de cada pais, este valor solo sirve para el real de un mes en curso
# para meses anteriores se toman los cierres, por esto no se toma la ultima ejecucion de cada mes
# se cambiara la fuente, commercial_prd.frio_perfecto_public.rojomasnegro_daily_{pais} a silver_prd.equipo_frio.semaforo_equipo_frio_{country}

for pais in LISTA_PAISES:
    rojomasnegro_daily_table = f"silver_prd.equipo_frio.semaforo_equipo_frio_{pais}"

    base = (
        spark.table(rojomasnegro_daily_table)
        .select(
            "cliente_id",
            "equipo_cat",
            "cantidad_equipos",
            "semaforo_0_cd",
            "fecha_ejecucion_dt",
            F.to_date(F.date_trunc("month", F.col("fecha_ejecucion_dt"))).alias("periodo_mes_dt")
        )
        .withColumn(
            "ultima_fecha_ejecucion_dt",
            F.max(F.col("fecha_ejecucion_dt")).over(Window.partitionBy(F.lit("1"))),
        )
        .filter(F.col("fecha_ejecucion_dt") == F.col("ultima_fecha_ejecucion_dt"))
        .drop("ultima_fecha_ejecucion_dt", "fecha_ejecucion_dt")
    )

    base_diaria = base_diaria.unionByName(base)

# COMMAND ----------

# importar la ultima ejecucion disponible de los cierres de cada mes

for pais in LISTA_PAISES:
    # LECTURA
    rojomasnegro_cierre_mes_table = f"commercial_prd.frio_perfecto_public.rojomasnegro_cierre_mes_{pais}"

    base = (
        spark.table(rojomasnegro_cierre_mes_table)
        .select(
            "cliente_id",
            "equipo_cat",
            "cantidad_equipos",
            "semaforo_0_cd",
            "fecha_ejecucion_dt",
            F.col("cierre_mes_dt").alias("periodo_mes_dt"),
            F.date_format(F.date_trunc("month", F.col("fecha_ejecucion_dt")), "yyyy-MM").alias("anio_mes_dt")
        )
        .withColumn(
            "ultima_fecha_ejecucion_dt",
            F.max(F.col("fecha_ejecucion_dt")).over(Window.partitionBy(F.col("anio_mes_dt"))),
        )
        .filter(F.col("fecha_ejecucion_dt") == F.col("ultima_fecha_ejecucion_dt"))
        .drop("ultima_fecha_ejecucion_dt", "fecha_ejecucion_dt", "anio_mes_dt")
    )

    base_cierre = base_cierre.unionByName(base)

# se coloco, este filtro ya que no habra mas data de cierre despues agosto 2025
base_cierre = (
    base_cierre
    .where(F.date_format(F.date_trunc("month", F.col("periodo_mes_dt")), "yyyy-MM") <= "2025-07")
)

# COMMAND ----------

# importar la ultima ejecucion disponible de los cierres de cada mes para la nueva fuente de agosto en adelante.

for pais in LISTA_PAISES:
    # LECTURA
    rojomasnegro_cierre_mes_table = f"silver_prd.equipo_frio.semaforo_equipo_frio_cierre_{pais}"

    rojomasnegro_cierre_mes_table = (
        spark.table(rojomasnegro_cierre_mes_table)
        .where(F.date_format(F.date_trunc("month", F.col("cierre_mes_dt")), "yyyy-MM") >= "2025-08")
    )

    base_n = (
        rojomasnegro_cierre_mes_table
        .select(
            "cliente_id",
            "equipo_cat",
            "cantidad_equipos",
            "semaforo_0_cd",
            "fecha_ejecucion_dt",
            F.col("cierre_mes_dt").alias("periodo_mes_dt"),
            F.date_format(F.date_trunc("month", F.col("fecha_ejecucion_dt")), "yyyy-MM").alias("anio_mes_dt")
        )
        .withColumn(
            "ultima_fecha_ejecucion_dt",
            F.max(F.col("fecha_ejecucion_dt")).over(Window.partitionBy(F.col("anio_mes_dt"))),
        )
        .filter(F.col("fecha_ejecucion_dt") == F.col("ultima_fecha_ejecucion_dt"))
        .drop("ultima_fecha_ejecucion_dt", "fecha_ejecucion_dt", "anio_mes_dt")
    )

    base_cierre_n = base_cierre_n.unionByName(base_n)

# COMMAND ----------

# se hace un pivot de la tabla para dejar una unica linea por cliente-mes, y tener el semaforo y cantidad de equipos de pepsi y cerveza en columnas distintas

base_final_df = (
    base_diaria
    .unionByName(base_cierre)
    .unionByName(base_cierre_n)
    .filter(F.col("equipo_cat").isNotNull())
    .groupBy("cliente_id", "periodo_mes_dt")
    .pivot("equipo_cat")
    .agg(F.first("semaforo_0_cd").alias("semaforo"), F.first("cantidad_equipos").alias("equipos"))
    .select(
        F.col("cliente_id"),
        F.col("periodo_mes_dt"),
        F.col("PEPSI_semaforo").alias("semaforo_pepsi_cd"),
        F.col("CERVEZA_semaforo").alias("semaforo_cerveza_cd"),
        F.col("PEPSI_equipos").alias("cantidad_equipos_pepsi_val"),
        F.col("CERVEZA_equipos").alias("cantidad_equipos_cerveza_val")
    )
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = mdi_frio_perfecto_historico_table

write_to_datalake(
    base_final_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
)
