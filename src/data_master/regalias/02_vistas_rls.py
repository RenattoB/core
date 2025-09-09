# Databricks notebook source
# COMMAND ----------
from src.project import task_init
# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------

invoice_royalties_table = conf.silver.tables.maestro_regalias_consolidado
invoice_royalties_rls = conf.silver.tables.maestro_regalias_rls
material_master_rls = conf.silver.tables.maestro_materiales_rls


paises_activos = list(conf.params.facturacion.paises_activos_regalias)


# COMMAND ----------

view_ddl = f"""
    CREATE OR REPLACE VIEW {invoice_royalties_rls} AS (
        SELECT fact.* FROM {invoice_royalties_table}_{conf.country_cd.lower()} fact
        INNER JOIN {material_master_rls} mat
        USING (material_id)
    )
"""

print(view_ddl)
display(spark.sql(view_ddl))
print(f"Vista creada: {invoice_royalties_rls}")
