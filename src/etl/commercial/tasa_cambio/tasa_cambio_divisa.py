# Databricks notebook source
# COMMAND ----------

# Importar librerias
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init

spark, dbutils, conf, docs = task_init()
# COMMAND ----------
BRONZE_CATALOG = conf.bronze_catalog

# COMMAND ----------

print(f"Parametros: {conf.params}")

# COMMAND ----------

# unity params
unity_db_name = f"{conf.commercial_catalog}"
unity_schema_name = "precios_public"

# COMMAND ----------

# Mensual

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}}
    {{view_description}}
    AS
    SELECT 
        DATE_TRUNC('MONTH', execution_date_dt) AS periodo_mes_dt,
        FCURR AS divisa_fuente_cd,
        TCURR AS divisa_destino_cd,
        UKURS AS tasa_cambio_divisa_val,
        "REAL" AS escenario_cd
    FROM {BRONZE_CATALOG}.sap_integration.tbl_gn_tcurr;
    """

unity_view_name = "divisa_tasa_cambio_mensual"
view_full_name = f"{unity_db_name}.{unity_schema_name}.{unity_view_name}"

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_full_name,
)
spark.sql(view_ddl)


# COMMAND ----------

# Diaria
unity_view_name = "divisa_tasa_cambio_diario"
view_full_name = f"{unity_db_name}.{unity_schema_name}.{unity_view_name}"

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}}
    {{view_description}}
    AS
    SELECT
    to_date(99999999 - CAST(GDATU as INT), 'yyyyMMdd') AS fecha_dt,
    FCURR AS divisa_fuente_cd,
    TCURR AS divisa_destino_cd,
    -- For some reason the factor is 0 sometimes so we transform it to 1 in that case
    CASE 
      WHEN UKURS > 0 THEN UKURS * IF(FFACT = 0, 1, FFACT) * IF(TFACT = 0, 1, TFACT)
      WHEN UKURS < 0 THEN 1 / (-UKURS * IF(FFACT = 0, 1, FFACT) * IF(TFACT = 0, 1, TFACT))
    END AS tasa_cambio_divisa_val
    -- We hardcode prd cause dev doesn't have get updated
    FROM bw_migracion_prd.bronze.tbl_gn_tcurr

    WHERE KURST = 'M'
    """

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_full_name,
)
spark.sql(view_ddl)

# COMMAND ----------

# We have seen that TCURR does not have complete data for all possible currency
# pairs on all days
# So now we create a table that has all possible combinations of currency pairs
# using the most recent exchange rate when it's not available in the table


# Se inicia coloca un rango de fechas suficientemente amplio
BEGIN_DATE = "1990-01-01"
END_DATE = "2050-12-31"

# se crea una vista con el total de dias existentes entre ese rango de fechas
df_exploded_dates = spark.sql(
    f"select explode(sequence(to_date('{BEGIN_DATE}'), to_date('{END_DATE}'), interval 1 day)) as fecha_dt"
)

df_currency_pairs = spark.sql(
    f"SELECT DISTINCT divisa_fuente_cd, divisa_destino_cd FROM {conf.commercial_catalog}.precios_public.divisa_tasa_cambio_diario"
)

df_divisa_expandido = df_exploded_dates.crossJoin(df_currency_pairs)

# Add the exchange rates explicitly available
df_divisa_tasa_cambio_diario = spark.sql(
    f"SELECT * FROM {conf.commercial_catalog}.precios_public.divisa_tasa_cambio_diario"
)

df_divisa_expandido = df_divisa_expandido.join(
    df_divisa_tasa_cambio_diario,
    on=["fecha_dt", "divisa_fuente_cd", "divisa_destino_cd"],
    how="left",
)

# Complete the unavailable exchange rates using a window function
# We do both a backfill and a forward fill, prioritizing the previous date that has data

df_divisa_expandido = df_divisa_expandido.withColumn(
    "tasa_cambio_divisa_val",
    F.coalesce(
        F.last("tasa_cambio_divisa_val", ignorenulls=True).over(
            Window.partitionBy("divisa_fuente_cd", "divisa_destino_cd")
            .orderBy("fecha_dt")
            .rowsBetween(Window.unboundedPreceding, 0)
        ),
        F.last("tasa_cambio_divisa_val", ignorenulls=True).over(
            Window.partitionBy("divisa_fuente_cd", "divisa_destino_cd")
            .orderBy(F.desc("fecha_dt"))
            .rowsBetween(Window.unboundedPreceding, 0)
        ),
    ),
)

# COMMAND ----------

# Save to Unity

unity_table_name = "divisa_tasa_cambio_diario_expandido"
table_full_name = f"{unity_db_name}.{unity_schema_name}.{unity_table_name}"
print(f"Saving to: {table_full_name}")

df_to_persist = docs.apply_databricks_table_metadata(
    df_divisa_expandido, table_full_name
)

write_to_datalake(
    df_to_persist,
    DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true"),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
    retention_days=7,
)

docs.alter_databricks_table_metadata(table_full_name)


# COMMAND ----------
# RLS

# Actually we don't do an RLS here, everyone has full access as it's kind of public data

rls_view_full_name = f"{unity_db_name}.{unity_schema_name}_rls.{unity_table_name}_rls"
view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS
    SELECT * FROM {table_full_name}
"""

rls_view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=rls_view_full_name,
)

spark.sql(rls_view_ddl)
