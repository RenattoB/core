# Databricks notebook source
# COMMAND ----------

from src.project import task_init

spark, _, conf, docs = task_init()

# COMMAND ----------

invoice_master_table = conf.silver.tables.maestro_facturacion_latest
invoice_master_rls = conf.silver.tables.maestro_facturacion_latest_rls
maestro_pedidos_table = conf.silver.tables.maestro_pedidos
maestro_pedidos_rls = conf.silver.tables.maestro_pedidos_rls
material_master_rls = conf.silver.tables.maestro_materiales_rls

# COMMAND ----------
# Maestro de facturacion RLS
view_ddl = f"""
    CREATE OR REPLACE VIEW {invoice_master_rls} AS (
        SELECT fact.* FROM {invoice_master_table} fact
        INNER JOIN {material_master_rls} mat
        USING (material_id)
    )
"""
# COMMAND ----------
print(view_ddl)
display(spark.sql(view_ddl))
print(f"Vista creada: {invoice_master_rls}")

# COMMAND ----------
# Maestro de Pedidos RLS
view_ddl = f"""
    CREATE OR REPLACE VIEW {maestro_pedidos_rls} AS (
        SELECT fact.* FROM {maestro_pedidos_table} fact
    )
"""
# COMMAND ----------
print(view_ddl)
display(spark.sql(view_ddl))
print(f"Vista creada: {maestro_pedidos_rls}")
