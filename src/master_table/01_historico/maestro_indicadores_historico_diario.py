# Databricks notebook source

# COMMAND ----------

from src.project import task_init
import pyspark.sql.functions as F
import datetime
import pytz
from dateutil.relativedelta import relativedelta
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark, _, conf, _ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
calendario_table = f"commercial_prd.calendario_public.calendario"
maestro_clientes_table = f"bi_prd.transversal.maestro_clientes"
indicadores_facturacion_table = f"commercial_prd.pedido_sugerido_public.indicadores_facturacion"
indicadores_facturacion_digital_table = f"commercial_prd.pedido_sugerido_public.indicadores_facturacion_digital"
indicadores_pedidos_con_compra_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_con_compra"
indicadores_pedidos_mostrados_y_con_compra_digital_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_mostrados_y_con_compra_digital"
indicadores_pedidos_mostrados_table = f"commercial_prd.pedido_sugerido_public.indicadores_pedidos_mostrados"
# LECTURA (ESCRITOS PREVIAMENTE EN EL ETL)
mdi_facturacion_historico_diario_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_historico_diario"
mdi_efectividad_atencion_diario_table = f"commercial_{conf.env}.cliente_private.mdi_efectividad_atencion_diario"
mdi_derivaciones_diario_table = f"commercial_{conf.env}.cliente_private.mdi_derivaciones_diario"
# ESCRITURA
maestro_indicadores_historico_diario_table = f"commercial_{conf.env}.cliente_public.maestro_indicadores_historico_diario"

# COMMAND ----------

# se parametrizan los meses hacia atras que se procesaran
# El valor que se manipula hace referencia a dias, por esto el valor minimo se ajusta al primer dia del mes de la cantidad de meses hacia atras que se indicaron
# por default esta en 2 indicando que se procesa el mes en curso y dos meses anteriores completos

MESES_DEL_PASADO_A_PROCESAR = 2

# Set date parameters directly instead of using widgets
default_min_date = (
    datetime.datetime.now(pytz.timezone("America/Guatemala"))
    - relativedelta(months=MESES_DEL_PASADO_A_PROCESAR)
).replace(day=1)

min_date_dt = default_min_date.date()
min_date_str = min_date_dt.strftime("%Y-%m-%d")
max_date_str = datetime.datetime.now(pytz.timezone("America/Guatemala")).strftime("%Y-%m-%d")
max_date_dt = datetime.datetime.strptime(max_date_str, "%Y-%m-%d").date()

print(f"Procesando historico de facturacion de {min_date_dt} a {max_date_dt}")

# COMMAND ----------

# se crea un maestro de dias para hacer un producto cartesiano contra clientes y contar para cada cliente con una aparición en
# cada dia independientemente si vendio o no
# se coloca filto posterior para procesar solo el periodo definido, se hace por fuera como un filtro adicional para que al procesar 
# historico no afecte el tiempo definido que es 1 año cerrado y el actual (generalmente se corre historico desde el 2000 para abarcar todos
# los registros

# Optimización: Usar PySpark en lugar de SQL
maestro_dias = (
    spark.table(calendario_table)
    .filter(
        F.col("fecha_dt").between(
            F.to_date(
                F.concat(
                    F.year(F.add_months(F.current_date(), -12)),
                    F.lit("-01-01")
                )
            ),
            F.current_date()
        )
    )
    .select("fecha_dt")
    .orderBy("fecha_dt")
    .filter(F.col("fecha_dt").between(min_date_str, max_date_str))
)

# COMMAND ----------

# Crear lista de sociedades basado en el archivo de parametros
LISTA_SOCIEDADES_COMERCIAL = [str(soc) for soc in conf.lista_sociedades_comercial]

# COMMAND ----------

# crear el dataframe de clientes con las combinaciones de dias del periodo definido

# Optimización: Usar PySpark en lugar de SQL
clientes_df = (
    spark.table(maestro_clientes_table)
    .filter(F.col("sociedad_de_ventas_id").isin(LISTA_SOCIEDADES_COMERCIAL))
    .select(
        "cliente_id",
        "pais_cd",
        "sociedad_de_ventas_id"
    )
    .crossJoin(maestro_dias)
)

# COMMAND ----------

# importar dataframe de indicadores de facturacion
facturacion_diario_df = spark.table(mdi_facturacion_historico_diario_table).drop("periodo_mes_dt")

# COMMAND ----------

# importar dataframe de indicadores de facturacion pedido sugerido digital y no digital
facturacion_ps_diario_df = spark.table(indicadores_facturacion_table).drop("periodo_mes_entrega_dt")
facturacion_ps_digital_diario_df = spark.table(indicadores_facturacion_digital_table).drop("periodo_mes_entrega_dt")

# COMMAND ----------

# importar dataframe de indicadores pedidos y materiales pedido sugerido digital y no digital
pedidos_ps_diario_df = spark.table(indicadores_pedidos_con_compra_table).drop("periodo_mes_dt")
pedidos_ps_digital_diario_df = spark.table(indicadores_pedidos_mostrados_y_con_compra_digital_table).drop("periodo_mes_dt")

# COMMAND ----------

# importar dataframe de logs pedidos y materiales pedido sugerido
logs_pedidos_ps_diario_df = spark.table(indicadores_pedidos_mostrados_table).drop("periodo_mes_dt")

# COMMAND ----------

# importar dataframe de atencion diaria
efectividad_atencion_diario_df = spark.table(mdi_efectividad_atencion_diario_table).drop("periodo_mes_dt")

# derivaciones
derivaciones_diario_df = spark.table(mdi_derivaciones_diario_table)

# COMMAND ----------

# unir dataframe que cuenta con las combinaciones de cada cliente para cada dia con el dataframe generado de indicadores de cada dominio

# IMPORTANTE: Unir en esta parte solo indicadore para los cuales hace sentido un redondeo o sustituir en una columna numerica un Null con 0
# ya que esto se hace mas adelante, de lo contrario unir el dataframe luego de esa parte

# Optimización: Repartición por clave de join
maestro_indicadores_historico_diario_df = (
    clientes_df
    .join(facturacion_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(facturacion_ps_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(facturacion_ps_digital_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(logs_pedidos_ps_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(pedidos_ps_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(pedidos_ps_digital_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(efectividad_atencion_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .join(derivaciones_diario_df.repartition(F.col("cliente_id")), on=["cliente_id", "fecha_dt"], how="left")
    .repartition(F.col("cliente_id"))
)

# COMMAND ----------

# se crea la lista de campos sobre los cuales se aplicara algun tratamiento

columnas_decimales = [
    columna
    for columna, tipo_datos in maestro_indicadores_historico_diario_df.dtypes
    if "double" in tipo_datos or "float" in tipo_datos
]

columnas_numericas = [
    columna
    for columna, tipo_datos in maestro_indicadores_historico_diario_df.dtypes
    if "double" in tipo_datos or "float" in tipo_datos or "int" in tipo_datos or "bigint" in tipo_datos or "long" in tipo_datos
]

# COMMAND ----------

# sobre los campos con decimales se hace un redondeo a 2 cifras
# sobre todos los campos numericos se completan todos los campos nulos con 0
# se eliminan todas las filas que no tinen ningun registro 

patron_columnas_filtro = "0" * len(columnas_numericas) 

maestro_indicadores_historico_diario_df = (
    maestro_indicadores_historico_diario_df.select(
        *[
            F.round(columna, 2).alias(columna) if columna in columnas_decimales else columna
            for columna in maestro_indicadores_historico_diario_df.columns
        ]
    )
    .fillna(0, subset=columnas_numericas)
    .withColumn(
        "columnas_numericas_concat",
        F.concat(*[F.round(columna, 0).cast("int") if columna in columnas_decimales else columna for columna in columnas_numericas])
    ) 
    .filter(F.col("columnas_numericas_concat") != patron_columnas_filtro)
    .drop('columnas_numericas_concat')
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = maestro_indicadores_historico_diario_table

write_to_datalake(
    maestro_indicadores_historico_diario_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"fecha_dt BETWEEN '{min_date_str}' AND '{max_date_str}'")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
    retention_days=7,
)

# COMMAND ----------

# Update liquid clustering in the table (if it already exists it's fine)
spark.sql(f"ALTER TABLE {table_full_name} CLUSTER BY (fecha_dt, cliente_id);")

# COMMAND ----------

# Run an optimize to make sure the data is well organized on the table
spark.sql(f"OPTIMIZE {table_full_name}")

# COMMAND ----------

# Agregar los pasos para creacion de vista RLS

CLIENTE_UNIFICADO_RLS_VIEW_NAME = f"silver_prd.cbc_master_rls.maestro_clientes_unicos_rls"
MAESTRO_INDICADORES_HISTORICO_DIARIO_RLS_VIEW_NAME = f"commercial_{conf.env}.cliente_public_rls.maestro_indicadores_historico_diario_rls"

view_ddl = f"""
    CREATE OR REPLACE VIEW {MAESTRO_INDICADORES_HISTORICO_DIARIO_RLS_VIEW_NAME} AS (
    SELECT mdihd.* FROM commercial_{conf.env}.cliente_public.maestro_indicadores_historico_diario mdihd
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""
spark.sql(view_ddl)
