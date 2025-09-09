# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pyspark.pandas as ps

from src.project import task_init
from src.utils.logging_config import get_logger

from pathlib import Path
from datetime import datetime as dt

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.utils.tz import get_current_date_str
from pycoritas.orchestration.databricks import resolve_full_table_path

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

#variables generales
fecha_ejecucion_dt = get_current_date_str()
country_config_eq = conf.country_cold_machine

# tablas de entrada
SILVER_COLD_MACHINE = conf.silver.tables.equipo_frio_base
SILVER_WELLINGTON_PRE = conf.silver.tables.equipo_frio_wellington_file
SILVER_WELLINGTON = conf.silver.tables.equipo_frio_wellington

# tablas de salida
SILVER_COLD_MACHINE_LATEST = conf.silver.tables.equipo_frio_base_latest
SILVER_WELLINGTON_PRE_LATEST = conf.silver.tables.equipo_frio_wellington_pre_latest
SILVER_WELLINGTON_LATEST = conf.silver.tables.equipo_frio_wellington_latest

# COMMAND ----------
# crear tablas daily
# equipo frio base equivalente a maestro_equipo_frio
df_cold_machine_daily = spark.table(
    SILVER_COLD_MACHINE
).where(
    F.col("fecha_ejecucion_dt") == fecha_ejecucion_dt
)

# guardo la tablita latest de equipo frio base
table_name_eq_base = SILVER_COLD_MACHINE_LATEST
path_table_eq_base = resolve_full_table_path(SILVER_COLD_MACHINE_LATEST)

logger.info(f"destino: {table_name_eq_base}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("overwriteSchema", "true")
)

# vamos a guardar la data,
write_to_datalake(
    df=df_cold_machine_daily,
    writer_placeholder=writer_placeholder,
    full_table_name=table_name_eq_base,
    full_table_path=path_table_eq_base,
)

# COMMAND ----------
# crear tablas daily para wellington pre
# equipo frio wellington equivalente a wellington_pre
df_wellington_pre_daily = spark.table(
    SILVER_WELLINGTON_PRE
).where(
    F.col("fecha_ejecucion_dt") == fecha_ejecucion_dt
)

# guardo la tablita latest de equipo frio base
table_name_welli_pre_daily = SILVER_WELLINGTON_PRE_LATEST
path_table_welli_pre_daily = resolve_full_table_path(SILVER_WELLINGTON_PRE_LATEST)

logger.info(f"destino: {table_name_welli_pre_daily}")

# configuramos el guardado
writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("overwriteSchema", "true")
)

# vamos a guardar la data,
write_to_datalake(
    df=df_wellington_pre_daily,
    writer_placeholder=writer_placeholder,
    full_table_name=table_name_welli_pre_daily,
    full_table_path=path_table_welli_pre_daily,
)

# COMMAND ----------
# creo o actualizo la vista de las tablas de wellington,
tablas_existentes = []

for pais, config in country_config_eq.items():

    if not config.get("sales_org"):  # si no tiene sales or es porque no tiene flujo equipo frio
        continue

    try:
        table_wellington_pais = f"{SILVER_WELLINGTON}_{pais.lower()}"

        # Acumular tabla para la vista
        tablas_existentes.append(f"SELECT * FROM {table_wellington_pais}")

        if tablas_existentes:
            union_query = "\nUNION ALL\n".join(tablas_existentes)
            spark.sql(f"""
                CREATE OR REPLACE VIEW {SILVER_WELLINGTON} AS
                {union_query}
            """)
        else:
            logger.warning("⚠️ No se creó la vista porque no se escribieron tablas.")
    except Exception as e:
        logger.error(f"❌ Error al procesar país: {pais}", exc_info=True)
        raise e

logger.info(f"✅ Vista {SILVER_WELLINGTON} creada con {len(tablas_existentes)} tablas.")

# COMMAND ----------
# guardo la tablita latest de wellington
df_wellington_daily = spark.table(
    SILVER_WELLINGTON
).where(
    F.col("fecha_ejecucion_dt") == fecha_ejecucion_dt
)

# guardo la tablita latest de wellington
table_name_wellington = SILVER_WELLINGTON_LATEST
path_table_wellington = resolve_full_table_path(SILVER_WELLINGTON_LATEST)

logger.info(f"destino: {table_name_wellington}")

# configuramos el guardado

writer_placeholder = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
    .option("overwriteSchema", "true")
)

# vamos a guardar la data, de los excels
write_to_datalake(
    df=df_wellington_daily,
    writer_placeholder=writer_placeholder,
    full_table_name=table_name_wellington,
    full_table_path=path_table_wellington,
)

# COMMAND ----------
# creamos o actualizamos las tablas rl's (maestro_equipo_frio_comercial_rls)
CLIENTE_UNIFICADO_RLS_VIEW_NAME = (
    f"silver_{conf.env}.cbc_master_rls.maestro_clientes_unicos_rls"
)

MAESTRO_EQUIPO_FRIO_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.equipo_frio_public_rls.maestro_equipo_frio_comercial_rls"
)

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT fact.* FROM {SILVER_COLD_MACHINE_LATEST} fact
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template = view_ddl_template,
    view_full_name = MAESTRO_EQUIPO_FRIO_RLS_VIEW_NAME,
)

spark.sql(view_ddl)

# COMMAND ----------
# creamos o actualizamos las tablas rl's (maestro_equipo_frio_mem_rls)
CLIENTE_UNIFICADO_RLS_VIEW_NAME = (
    f"silver_{conf.env}.cbc_master_rls.maestro_cliente_rls"
)

MAESTRO_EQUIPO_FRIO_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.equipo_frio_public_rls.maestro_equipo_frio_mem_rls"
)

view_name = MAESTRO_EQUIPO_FRIO_RLS_VIEW_NAME

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT fact.* FROM {SILVER_COLD_MACHINE_LATEST} fact
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (sociedad_de_ventas_id)
    )
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_name,
)
spark.sql(view_ddl)

# COMMAND ----------
# creamos o actualizamos las tablas rl's (wellington_daily_rls)
CLIENTE_UNIFICADO_RLS_VIEW_NAME = (
    f"silver_{conf.env}.cbc_master_rls.maestro_clientes_unicos_rls"
)

WELLINGTON_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.frio_perfecto_public_rls.wellington_daily_rls"
)

view_name = WELLINGTON_RLS_VIEW_NAME

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT t.* FROM {SILVER_WELLINGTON_LATEST} t
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_name,
)
spark.sql(view_ddl)

# COMMAND ----------
# creamos o actualizamos las tablas rl's (wellington_preprocesada_daily_rls)
MATRIX_ACCESS_COUNTRY = (
    f"commercial_{conf.env}.estructura_comercial_public_rls.matriz_acceso_comercial_pais_completo_rls"
)

WELLINGTON_PRE_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.frio_perfecto_public_rls.wellington_preprocesada_daily_rls"
)

view_name = WELLINGTON_PRE_RLS_VIEW_NAME

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT t.* FROM {SILVER_WELLINGTON_PRE_LATEST} t
    INNER JOIN {MATRIX_ACCESS_COUNTRY} cli
    USING (pais_cd)
    )
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_name,
)
spark.sql(view_ddl)