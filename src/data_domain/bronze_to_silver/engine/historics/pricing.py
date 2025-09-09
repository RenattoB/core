# Databricks notebook source
# COMMAND ----------
import logging

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.tz import get_current_date
from pyspark.sql.utils import AnalysisException

from src.project import task_init

# COMMAND ----------

log = logging.getLogger(__name__)

spark, _, conf, docs = task_init()

country_cd = conf.country_cd
prices_per_country = f"{conf.silver.tables.engine_prices}_{country_cd}"
prices_historic = f"{conf.silver.tables.engine_prices_historic}_{country_cd}"


try:
    # read initial data with delta conector directly
    historic_df = DeltaTable.forName(spark, prices_historic)
except AnalysisException:
    # probably no data present, so we copy it completely
    write_to_datalake(
        spark.read.table(prices_per_country).withColumn(
            "fecha_actualizacion_dt", F.lit(get_current_date())
        ),
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .clusterBy(
                "organizacion_de_ventas_id",
                "oficina_de_ventas_id",
                "material_id",
            )
        ),
        full_table_name=prices_historic,
        full_table_path=resolve_full_table_path(prices_historic),
    )

    historic_df = DeltaTable.forName(spark, prices_historic)

# Now we only want to insert whatever it is that's new and replace (if any)

(
    historic_df.alias("historic")
    .merge(
        spark.read.table(prices_per_country)
        .withColumn("fecha_actualizacion_dt", F.lit(get_current_date()))
        .alias("current"),
        """
            current.material_id = historic.material_id
            and current.price_val = historic.price_val
            and current.oficina_de_ventas_id = historic.oficina_de_ventas_id
            and current.organizacion_de_ventas_id = historic.organizacion_de_ventas_id
        """,
    )
    .whenNotMatchedInsertAll()
).execute()
