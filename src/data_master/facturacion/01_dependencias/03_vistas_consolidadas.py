# Databricks notebook source
# COMMAND ----------

from src.project import task_init

spark, _, conf, docs = task_init()

# COMMAND ----------

invoice_master_table = conf.silver.tables.maestro_facturacion_latest_consolidado
invoice_master_rls = conf.silver.tables.maestro_facturacion_latest_consolidado_rls
maestro_pedidos_table = conf.silver.tables.maestro_pedidos_consolidado
maestro_pedidos_rls = conf.silver.tables.maestro_pedidos_consolidado_rls
material_master_rls = conf.silver.tables.maestro_materiales_rls

paises_activos = list(conf.params.facturacion.paises_activos_regalias)

# COMMAND ----------
# Vistas consolidadas

tables_to_union = [invoice_master_table, maestro_pedidos_table]
for table in tables_to_union:
    view_ddl = f"CREATE OR REPLACE VIEW {table} AS ("

    for pais in paises_activos:
        view_ddl += f"""
        SELECT *, '{pais.lower()}' AS codigo_pais FROM {table}_{pais.lower()}
        UNION ALL"""

    view_ddl = view_ddl.rstrip("UNION ALL") + ")"
    display(spark.sql(view_ddl))
    print(f"Vista creada: {table}")


# COMMAND ----------
# Maestro Facturacion consolidado RLS

rls_ddl = f"""
CREATE OR REPLACE VIEW {invoice_master_rls} AS (
    SELECT fact.* FROM {invoice_master_table} fact
    INNER JOIN {material_master_rls} mat
    USING (material_id)
);
"""
print(rls_ddl)
display(spark.sql(rls_ddl))
print(f"Vista creada: {invoice_master_rls}")

# COMMAND ----------
# Maestro Pedidos consolidado RLS
views_to_rls = [[invoice_master_table, invoice_master_rls], [maestro_pedidos_table, maestro_pedidos_rls]]

rls_ddl = f"""
CREATE OR REPLACE VIEW {maestro_pedidos_rls} AS (
    SELECT fact.* FROM {maestro_pedidos_table} fact
);
"""
print(rls_ddl)
display(spark.sql(rls_ddl))
print(f"Vista creada: {maestro_pedidos_rls}")