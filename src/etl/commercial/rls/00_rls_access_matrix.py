# Databricks notebook source

# COMMAND ----------
import pyspark.sql.functions as F

from src.project import task_init
from pycoritas.orchestration.databricks import resolve_full_table_path

spark, dbutils, conf, docs = task_init()

# COMMAND ----------

DATA_LAKE_URI = conf.dls.dls_uri
MATRIX_TABLE = conf.commercial.tables.matriz_acceso_commercial
MATRIZ_TABLE_RLS = conf.commercial.tables.matriz_acceso_commercial_rls
MATRIX_TABLE_COUNTRY = conf.commercial.tables.matriz_acceso_commercial_pais_completo
MATRIX_TABLE_COUNTRY_RLS = conf.commercial.tables.matriz_acceso_commercial_pais_completo_rls

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)

t001_table = f"{BRONZE_CATALOG}.sap_integration.T001"

# COMMAND ----------

# Load the access matrix from an Excel file
df_access_matrix = (
    spark.read.format("com.crealytics.spark.excel")
    .options(header=True, inferSchema=True)
    .load(
        "abfss://zona-crudos@datalakecentralprd.dfs.core.windows.net/maestros/Roles_de_seguridad/Modelo_de_ventas/Matriz roles de seguridad modelo de ventas azure.xlsx"
    )
    .toDF(
        "sociedad_de_ventas_id",
        "region_comercial_id",
        "oficina_de_ventas_id",
        "ruta_supervisor_id",
        "ruta_id",
        "ramo_cat",
        "franquicia_cd",
        "material_negocio_cd",
        "material_categoria_cd",
        "material_marca_cd",
        "email_txt"
    )
    .filter(F.col("email_txt").isNotNull())
    .dropDuplicates()
)

# COMMAND ----------

# Save the tables
path_matrix_table = resolve_full_table_path(MATRIX_TABLE)
print(f"Persisting {MATRIX_TABLE} on \n{path_matrix_table}.")

(
    df_access_matrix.write.mode("overwrite")
    .option("path", path_matrix_table)
    .option("mergeSchema", "true")
    .option("overwriteSchema", "true")
    .saveAsTable(MATRIX_TABLE)
)

docs.alter_databricks_table_metadata(MATRIX_TABLE)

# COMMAND ----------

# Create a private view
private_view_full_name = MATRIX_TABLE.replace("public", "private")

try:
    spark.sql(f"DROP TABLE IF EXISTS {private_view_full_name}")
except Exception:
    pass

spark.sql(
    f"""
    CREATE OR REPLACE VIEW {private_view_full_name} AS 
    ( 
        SELECT * FROM {MATRIX_TABLE}
    )
    """
)

# COMMAND ----------

# Create a view with restricted access (RLS)
ACCESS_MATRIX_RLS_VIEW_NAME = MATRIZ_TABLE_RLS

view_ddl_template = f"""
CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS 
( 
    SELECT * FROM {MATRIX_TABLE} 
    WHERE email_txt = CURRENT_USER()
)
"""

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=ACCESS_MATRIX_RLS_VIEW_NAME,
)

spark.sql(view_ddl)

# COMMAND ----------

# Create the country-level access matrix
df_mapping_pais_sociedad = (
    spark.table(t001_table)
    .select(
        F.col("BUKRS").alias("sociedad_de_ventas_id"),
        F.col("LAND1").alias("pais_cd")
    )
    .distinct()
)

df_access_matrix_full_pais = spark.sql(
    f"""
    SELECT sociedad_de_ventas_id, email_txt
    FROM {MATRIX_TABLE}
    WHERE region_comercial_id = '*' 
    AND oficina_de_ventas_id = '*'
    AND ruta_supervisor_id = '*'
    AND ruta_id = '*'
"""
)

df_access_matrix_country = (
    df_access_matrix_full_pais.join(
        df_mapping_pais_sociedad, on="sociedad_de_ventas_id", how="left"
    )
    .select("pais_cd", "email_txt")
    .drop_duplicates()
)

# COMMAND ----------

# Save the country-level access matrix
path_matrix_country_table = resolve_full_table_path(MATRIX_TABLE_COUNTRY)
print(f"Persisting {MATRIX_TABLE_COUNTRY} on \n{path_matrix_country_table}.")

(
    df_access_matrix_country.write.mode("overwrite")
    .option("path", path_matrix_country_table)
    .option("mergeSchema", "true")
    .option("overwriteSchema", "true")
    .saveAsTable(MATRIX_TABLE_COUNTRY)
)

docs.alter_databricks_table_metadata(MATRIX_TABLE_COUNTRY)

# COMMAND ----------

# Create a view with restricted access for the country-level matrix
ACCESS_MATRIX_PAIS_COMPLETO_RLS_VIEW_NAME = MATRIX_TABLE_COUNTRY_RLS

view_ddl_template = f"""
CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS 
( 
    SELECT * FROM {MATRIX_TABLE_COUNTRY} 
    WHERE email_txt = CURRENT_USER()
)
"""

view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=ACCESS_MATRIX_PAIS_COMPLETO_RLS_VIEW_NAME,
)

spark.sql(view_ddl)

# COMMAND ----------

# Create exploded views for granular access
columns_hierarchy = ["ruta_id"]

for col in columns_hierarchy:
    view_full_name = f"commercial_{conf.env}.estructura_comercial_public.matriz_acceso_comercial_{col}"

    view_ddl_template = f"""
        CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
            SELECT DISTINCT cli.{col}, email_txt
            FROM silver_{conf.env}.cbc_master.maestro_cliente cli
            INNER JOIN {MATRIX_TABLE} roles
            ON 
            (roles.sociedad_de_ventas_id = '*' OR roles.sociedad_de_ventas_id = cli.sociedad_de_ventas_id) 
            AND (roles.region_comercial_id = '*' OR roles.region_comercial_id = cli.region_comercial_id)
            AND (roles.oficina_de_ventas_id = '*' OR roles.oficina_de_ventas_id = cli.oficina_de_ventas_id)
            AND (roles.ruta_supervisor_id = '*' OR roles.ruta_supervisor_id = cli.ruta_supervisor_id)
            AND (roles.ruta_id = '*' OR roles.ruta_id = cli.ruta_id)
            AND (roles.ramo_cat = '*' OR roles.ramo_cat = cli.ramo_cat)
        )
        """

    view_ddl = docs.apply_databricks_view_metadata(
        view_ddl_template, view_full_name)
    spark.sql(view_ddl)

    rls_view_full_name = f"commercial_{conf.env}.estructura_comercial_public_rls.matriz_acceso_comercial_{col}_rls"
    view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS 
    ( SELECT * FROM {view_full_name} WHERE email_txt = CURRENT_USER() )
    """

    view_ddl = docs.apply_databricks_view_metadata(
        view_ddl_template, rls_view_full_name)
    spark.sql(view_ddl)

# COMMAND ----------