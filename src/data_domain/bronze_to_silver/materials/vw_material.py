# Databricks notebook source
# COMMAND ----------

from src.project import task_init

spark, _, conf, docs = task_init()

# COMMAND ----------

MATERIAL_MASTER = conf.silver.tables.maestro_materiales
MATERIAL_MASTER_RLS = conf.silver.tables.maestro_materiales_rls
MATRIZ_ACCESO = conf.commercial.tables.matriz_acceso_commercial_rls

vw_creation_query_blocks = ["""
CREATE OR REPLACE VIEW {view_name}
{view_description}
AS
WITH maestro_materiales AS (
  SELECT *
  FROM {MATERIAL_MASTER}
)
SELECT * EXCEPT (row_nr_aux_rls)
FROM (
  SELECT
    mat.*,
    ROW_NUMBER() OVER (PARTITION BY mat.material_id ORDER BY 'foo') AS row_nr_aux_rls
  FROM maestro_materiales AS mat
  INNER JOIN {MATRIZ_ACCESO} AS roles
    ON (
         roles.franquicia_cd = '*'
         OR roles.franquicia_cd = mat.franquicia_cd
       )
       AND (
         roles.material_negocio_cd = '*'
         OR roles.material_negocio_cd = mat.material_negocio_cd
       )
       AND (
         roles.material_categoria_cd = '*'
         OR roles.material_categoria_cd = mat.material_categoria_cd
       )
       AND (
         roles.material_marca_cd = '*'
         OR roles.material_marca_cd = mat.material_marca_cd
       )
)
WHERE row_nr_aux_rls = 1
"""]
# COMMAND ----------

unity_params = {
    "env": conf.env,
    "MATERIAL_MASTER": MATERIAL_MASTER,
    "MATRIZ_ACCESO": MATRIZ_ACCESO,
    "view_name": MATERIAL_MASTER_RLS,
    "view_description": "-- Vista RLS para maestro_material"
}

# COMMAND ----------

for block in vw_creation_query_blocks:
    view_ddl = block.format(**unity_params)
    spark.sql(view_ddl)
    print(f"Vista creada: {unity_params['view_name']}")
