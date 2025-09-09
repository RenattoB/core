# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
dias_habiles_por_sociedad_table = f"commercial_prd.calendario_public.dias_habiles_por_sociedad"
features_poi_table = f"commercial_prd.cliente_private.features_poi"
# LECTURA (ESCRITO PREVIAMENTE EN EL ETL)
maestro_indicadores_historico_table = f"commercial_{conf.env}.cliente_public.maestro_indicadores_historico"
mdi_fecha_primer_ultimo_pedido_historico_table = f"commercial_{conf.env}.cliente_private.mdi_fecha_primer_ultimo_pedido_historico"
# ESCRITURA
maestro_indicadores_mes_actual_table = f"commercial_{conf.env}.cliente_public.maestro_indicadores_mes_actual"

# COMMAND ----------

# Se importa el master table historico solo en el mes actual
# Optimización: Usar PySpark en lugar de SQL
maestro_indicadores_mes_actual_df = (
    spark.table(maestro_indicadores_historico_table)
    .filter(F.col("periodo_mes_dt") == F.to_date(F.date_trunc("MONTH", F.current_date())))
)

# COMMAND ----------

# importar dataframe de fecha primer y ultimo pedido
fecha_pedidos_df = spark.table(mdi_fecha_primer_ultimo_pedido_historico_table)

# COMMAND ----------

# importar dataframe de dias habiles
# Optimización: Usar PySpark en lugar de SQL
dias_habiles_df = (
    spark.table(dias_habiles_por_sociedad_table)
    .select("sociedad_de_ventas_id", "periodo_mes_dt", "factor_tendencia_preventa_val")
)

# COMMAND ----------

# se hace union contra las fechas de pedidos y los dias habiles
# Optimización: Repartición por clave de join
maestro_indicadores_mes_actual_df = (
    maestro_indicadores_mes_actual_df
    .join(fecha_pedidos_df.repartition(F.col("cliente_id")), on=["cliente_id"], how="left")
    .join(dias_habiles_df.repartition(F.col("sociedad_de_ventas_id")), on=["sociedad_de_ventas_id", "periodo_mes_dt"], how="left")
)

# COMMAND ----------

# se crea una lista para iterar sobre ella y obtener los dias transcurridos desde primer y ultimo pedido digital, no digital y total
LISTA_DIA_PEDIDOS = [
    "primer_pedido",
    "primer_pedido_digital",
    "primer_pedido_no_digital",
    "ultimo_pedido",
    "ultimo_pedido_digital",
    "ultimo_pedido_no_digital"
]

# COMMAND ----------

# se crea una lista para iterar sobre ella y obtener la tendencia de cajas fisicas y facturacion
LISTA_INDICADORES_TENDENCIA = [
    "cajas_fisicas",
    "cajas_fisicas_digital",
    "cajas_fisicas_no_digital",
    "facturacion_neta_sin_impuesto",
    "facturacion_neta_sin_impuesto_digital",
    "facturacion_neta_sin_impuesto_no_digital",
    #"cajas_fisicas_ps",
    #"facturacion_neta_sin_impuesto_ps"
]

# COMMAND ----------

# calcular los dias transcurridos desde primer y ultimo pedido, asi como las tendencia de los indicadores de facturacion y cajas fisicas
maestro_indicadores_mes_actual_df = maestro_indicadores_mes_actual_df.selectExpr(
    "*",
    *(
        f"DATEDIFF(DAY, {dia_pedido}_dt, GETDATE()) AS dias_desde_{dia_pedido}_val"
        for dia_pedido in LISTA_DIA_PEDIDOS
    ),
    *(
        f"{indicador}_val * factor_tendencia_preventa_val AS {indicador}_tendencia_val"
        for indicador in LISTA_INDICADORES_TENDENCIA
    ),
).drop("factor_tendencia_preventa_val")

# COMMAND ----------

# Añadir puntos de interés
# Optimización: Usar PySpark en lugar de SQL
features_poi = spark.table(features_poi_table)

# Optimización: Repartición por clave de join
maestro_indicadores_mes_actual_df = (
    maestro_indicadores_mes_actual_df
    .join(features_poi.repartition(F.col("cliente_id")), on="cliente_id", how="left")
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = maestro_indicadores_mes_actual_table

write_to_datalake(
    maestro_indicadores_mes_actual_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
    retention_days=7,
)

# Update liquid clustering in the table (if it already exists it's fine)
spark.sql(f"ALTER TABLE {table_full_name} CLUSTER BY (cliente_id);")

# COMMAND ----------

# Run an optimize to make sure the data is well organized on the table
spark.sql(f"OPTIMIZE {table_full_name}")

# COMMAND ----------

# Agregar los pasos para creacion de vista RLS
CLIENTE_UNIFICADO_RLS_VIEW_NAME = f"silver_prd.cbc_master_rls.maestro_clientes_unicos_rls"
MAESTRO_INDICADORES_MES_ACTUAL_RLS_VIEW_NAME = f"commercial_{conf.env}.cliente_public_rls.maestro_indicadores_mes_actual_rls"

view_ddl = f"""
    CREATE OR REPLACE VIEW {MAESTRO_INDICADORES_MES_ACTUAL_RLS_VIEW_NAME} AS (
    SELECT mdi.* FROM commercial_{conf.env}.cliente_public.maestro_indicadores_mes_actual mdi
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""
spark.sql(view_ddl)
