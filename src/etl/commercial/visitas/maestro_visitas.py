# Databricks notebook source

# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T
from src.project import task_init

spark, dbutils, conf, docs = task_init()

# COMMAND ----------

VISITAS_MC1 = conf.commercial.tables.visitas_mc1
VISITAS_CAPULLO = conf.commercial.tables.visitas_capullo
VISITAS_POWERSTREET = conf.commercial.tables.visitas_powerstreet
MAESTRO_VISITAS = conf.commercial.tables.maestro_visitas
MAESTRO_CLIENTE_RLS = conf.silver.tables.maestro_cliente_rls
MAESTRO_VISITAS_RLS = conf.commercial.tables.maestro_visitas_rls

VISITA_PRESENCIAL_METRES_THRESHOLD = 100

# COMMAND ----------

df_visits_mc1 = spark.sql(
    f"SELECT * FROM {VISITAS_MC1}"
)
df_visits_cap = spark.sql(
    f"SELECT * FROM {VISITAS_CAPULLO}"
)
df_visits_pwst = spark.sql(
    f"SELECT * FROM {VISITAS_POWERSTREET}"
)

# COMMAND ----------

# Create a unified view with the columns that all tables have in common
cap_cols = df_visits_cap.columns
mc1_cols = df_visits_mc1.columns
pwst_cols = df_visits_pwst.columns

common_cols = [c for c in cap_cols if c in mc1_cols and c in pwst_cols]
view_full_name = MAESTRO_VISITAS

# We will add motivo_no_venta manually cause it's not standardized in visit tables
view_ddl_template = f""" 
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS 
    SELECT 
    *,
    CASE WHEN distancia_visita_metros_val < {VISITA_PRESENCIAL_METRES_THRESHOLD} THEN 1 ELSE 0 END AS visita_presencial_flag
    FROM (
        (SELECT 
        {', '.join(common_cols)}
        , motivo_no_venta_cat AS motivo_no_venta_txt
        , 'MC1' AS fuente_visita_cd 
        FROM {VISITAS_MC1}
        )
        UNION ALL 
        (SELECT 
        {', '.join(common_cols)}
        , motivo_no_venta_txt
        , 'CAP' AS fuente_visita_cd
        FROM {VISITAS_CAPULLO}
        )
        UNION ALL 
        (SELECT 
        {', '.join(common_cols)}
        ,  NULL AS motivo_no_venta_txt
        , 'PWST' AS fuente_visita_cd
        FROM {VISITAS_POWERSTREET}
        )
    )
"""

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_full_name,
)

spark.sql(view_ddl)

# COMMAND ----------

### Vista RLS

CLIENTE_UNIFICADO_RLS_VIEW_NAME = MAESTRO_CLIENTE_RLS

view_full_name = MAESTRO_VISITAS_RLS

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT vis.* EXCEPT (latitud_visita_val, longitud_visita_val, latitud_cliente_val, longitud_cliente_val),
    CASE WHEN is_account_group_member('cbc-client-coordinates-allowlist') THEN latitud_visita_val ELSE NULL END AS latitud_visita_val, 
    CASE WHEN is_account_group_member('cbc-client-coordinates-allowlist') THEN longitud_visita_val ELSE NULL END AS longitud_visita_val, 
    CASE WHEN is_account_group_member('cbc-client-coordinates-allowlist') THEN latitud_cliente_val ELSE NULL END AS latitud_cliente_val, 
    CASE WHEN is_account_group_member('cbc-client-coordinates-allowlist') THEN longitud_cliente_val ELSE NULL END AS longitud_cliente_val
    FROM {MAESTRO_VISITAS} vis
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_full_name,
)
spark.sql(view_ddl)
