# Databricks notebook source
# COMMAND ----------
import pyspark.sql.functions as F
import os

from src.project import task_init
from src.utils.logging_config import get_logger
from src.utils.validations.cold_machine import generic_cold_machine_union

from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.mongo_db import write_df_to_mongo_optimized

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

#variables generales
BRONZE_CATALOG = conf.bronze_catalog
fecha_ejecucion_dt = get_current_date_str()
config_cold_machine = conf.country_cold_machine  # tipo: ojo esta variale esta en el conf, donde coloco varias configuraciones.

# tablas de entrada
equi_table = f"{BRONZE_CATALOG}.sap_integration.eqkt"
EQUIPO_FRIO_API_DAILY = conf.silver.tables.equipo_frio_actualizacion

# tabla de salida
commercial_full_table_name = "este flujo guarda a Mongo"

# Te puedes borrar todos estos print si quieres son por gusto elige printear como quieras lo que quieras
logger.info("Fecha de ejecución: %s", fecha_ejecucion_dt)
logger.info("Tabla de destino: %s", commercial_full_table_name)

# COMMAND ----------
# leo tabla bronze
equipo_frio_name = spark.table(equi_table).select(
    F.col("EQUNR").alias("cooler_id"),
    F.col("EQKTX").alias("name")
)

# genero el union en base a la lista de configuracion de equipo frio, ya que no todos los paises tiene equipo frio
# es ese union algo feo que se hacia ante ahora es mas controlado y si se activa algun pais lo tomara en cuenta :)
# siempre y cuando tenga un flujo de equipo frio
cold_machine = generic_cold_machine_union(spark, EQUIPO_FRIO_API_DAILY, config_cold_machine, None, None)

# COMMAND ----------
# Transform the cold_machine DataFrame by exploding the nested 'machines' array into individual rows
exploded_cold_machine_df = (
    cold_machine
    .withColumn("cooler", F.explode("listColdMachine"))
    .select(
        F.col("country"),
        F.col("route"),
        F.col("idCustomer"),
        F.col("trafficLightsMonthOne"),
        F.col("trafficLightsMonthTwo"),
        F.col("trafficLightsMonthThree"),
        F.col("cooler.cooler_id").alias("cooler_id"),
        F.col("cooler.serie").alias("serie"),
        F.col("cooler.model").alias("model"),
        F.col("cooler.status_leido_este_mes_bool").alias("status_leido_este_mes_bool")
    )
)

# COMMAND ----------
# join with sap table to get the names from each cooler to enrich dataset
joined_exploded = exploded_cold_machine_df.join(
    equipo_frio_name,
    on="cooler_id",
    how="left"
)

# with enriched dataset, reaggregate all the cold machines per client into a list
reaggregated = joined_exploded.groupBy(
    "country", "route", "idCustomer",
    "trafficLightsMonthOne", "trafficLightsMonthTwo", "trafficLightsMonthThree"
).agg(
    F.collect_list(
        F.struct(
            "name", "serie", "model",
            F.col("status_leido_este_mes_bool").alias("coolerScan")
        )
    ).alias("coolersDetails")
)

# select only needed data to pass to mongo
core_cold_machine = reaggregated.select(
    F.col("country").alias("countryCode"),
    F.col("route").alias("routeId"),
    F.col("idCustomer").alias("clientId"),
    F.struct(
        F.col("trafficLightsMonthOne").alias("month2"),
        F.col("trafficLightsMonthTwo").alias("month1"),
        F.col("trafficLightsMonthThree").alias("month0"),
        F.col("coolersDetails")
    ).alias("coolers")
)

# COMMAND ----------
# listo primera task todo bonito a guardar

write_df_to_mongo_optimized(
    # groups_df,
    core_cold_machine,
    "overwrite",
    conf.mongo_di.db,
    conf.mongo_di.cold_machine,
    os.environ["MONGO_AD_URI"]
)