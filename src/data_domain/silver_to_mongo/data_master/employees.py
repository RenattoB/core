# Databricks notebook source
# COMMAND ----------

import os
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pyspark.sql.window as W
from pyspark.sql.types import StringType
from pycoritas.connectors.mongo_db import (
    get_schema_from_conf,
    write_df_to_mongo,
    write_df_to_mongo_optimized,
    read_df_from_mongo,
)

# from src.utils.cdc import purge_collection
from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
DATA_MASTER_EMPLOYEE_PKS = conf.etls.estructura_comercial.data_master_employee_pks
DATA_MASTER_EMPLOYEE_PKS_STR = ",".join(DATA_MASTER_EMPLOYEE_PKS)
DATA_MASTER_EMPLOYEE_COLS = conf.etls.estructura_comercial.data_master_employee_cols
DATA_MASTER_EMPLOYEE_LITS = conf.etls.estructura_comercial.data_master_employee_lits
EXPECTED_EMPLOYEE_SCHEMA = get_schema_from_conf(conf.mongo_dm.db,conf.mongo_dm.employees)
tabla_ejecutivo_ventas_ampliado     = conf.commercial.tables.ejecutivo_ventas_nombre_ampliado

# COMMAND ----------

country_df = spark.sql(f"""
SELECT DISTINCT
t1.VKORG as organizacion_de_ventas_id, t2.LAND1 as pais_cd
FROM {BRONZE_CATALOG}.sap_integration.tvko as t1
inner join {BRONZE_CATALOG}.sap_integration.t001 as t2 on t1.BUKRS = t2.bukrs
""")

# COMMAND ----------

ejecutivo_ventas_ampliado_df = (
    spark.read.table(tabla_ejecutivo_ventas_ampliado)
    .filter(
        (F.col("fecha_inicio_dt") <= F.current_date()) &
        (F.col("fecha_fin_dt")   >= F.current_date()) &
        (F.col("fecha_inicio_validez_dt") <= F.current_date()) &
        (F.col("fecha_fin_validez_dt")   >= F.current_date())
    )
    .withColumn("personal_id", F.col("personal_id").cast(StringType()))
)

# Seleccionar el Registro Más Reciente por "ruta_id"
ventana = W.Window.partitionBy("ruta_id")\
                .orderBy(F.col("fecha_modificacion_dt").desc(),
                         F.col("fecha_inicio_validez_dt").desc())

ejecutivo_ventas_ampliado_df = (
    ejecutivo_ventas_ampliado_df.withColumn("row", F.row_number().over(ventana))
    .filter(F.col("row") == 1)
    .drop("row")
)

# COMMAND ----------

employees_df = ejecutivo_ventas_ampliado_df.join(
    country_df,
    on="organizacion_de_ventas_id",
    how="inner"
).select(
#   "_id": {
#     "$oid": "67f061491047606bc27d8174"
#   },
  *[F.col(k).alias(v) for k,v in DATA_MASTER_EMPLOYEE_PKS.items()],
  *[F.col(k).alias(v) for k,v in DATA_MASTER_EMPLOYEE_COLS.items()],
  *[F.expr(v).alias(k) for k,v in DATA_MASTER_EMPLOYEE_LITS.items()],
).to(EXPECTED_EMPLOYEE_SCHEMA).drop("_id")

# COMMAND ----------

existing_employees = read_df_from_mongo(
    conf.mongo_dm.db,
    conf.mongo_dm.employees,
    os.environ["MONGO_APP_URI"]
)

# COMMAND ----------

to_update_employees = employees_df.join(
    existing_employees.filter(
        "source == 'SAP' and assigned is FALSE"
    ).select(*list(DATA_MASTER_EMPLOYEE_PKS.keys()), "_id"),
    on=list(DATA_MASTER_EMPLOYEE_PKS.keys()),
    how="inner",
).withColumn(
    "_id",
    F.concat(F.lit("{ '$oid' : '"), F.col("_id"), F.lit("' }")),
)


# COMMAND ----------

if not to_update_employees.isEmpty():
    #elimino la columna personal_id para la actualizacion de mongo ya que cuando la data viaja a mongo, el personal_id no respeta el tipo de dato
    #en la actualizacion la llave es el id_ de mongo, ya no es necesario sobre escribir el personal_id, ya que este no cambia
    cols_to_write = [c for c in to_update_employees.columns if c != "personal_id"]

    write_df_to_mongo_optimized(
        to_update_employees.select(*cols_to_write),
        mode="append",
        db=conf.mongo_dm.db,
        collection=conf.mongo_dm.employees,
        mongo_uri=os.environ["MONGO_APP_URI"],
        new_ids="_id",
        convert_json=True,
    )

# COMMAND ----------

new_employees = employees_df.join(
    existing_employees,
    on=list(DATA_MASTER_EMPLOYEE_PKS.keys()),
    how="left_anti"
).withColumn("personal_id", F.col("personal_id").cast(StringType()))

# COMMAND ----------

if not new_employees.isEmpty():
    write_df_to_mongo_optimized(
        new_employees.repartition(1024, *list(DATA_MASTER_EMPLOYEE_PKS.keys())),
        "append",
        conf.mongo_dm.db,
        conf.mongo_dm.employees,
        os.environ["MONGO_APP_URI"],
        new_ids=DATA_MASTER_EMPLOYEE_PKS_STR,
        drop_index=False,
        max_batch_size="5120",
    )
