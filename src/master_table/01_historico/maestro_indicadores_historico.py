# Databricks notebook source

# COMMAND ----------

# configuracion pycoritas
from src.project import task_init
import pyspark.sql.functions as F
from pyspark.sql import Window
import datetime
import pytz
from dateutil.relativedelta import relativedelta

from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

spark,_, conf,_ = task_init()

# Configurar Adaptive Query Execution para mejor rendimiento
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64m")

# COMMAND ----------

# Declaración de tablas
# LECTURA
calendario_table = f"commercial_prd.calendario_public.calendario"
maestro_clientes_table = f"bi_prd.transversal.maestro_clientes"

# COMMAND ----------

# Usar la misma lógica de fecha que el notebook (2 años desde la fecha actual)
default_max_date = datetime.datetime.now(pytz.timezone("America/Guatemala")) - relativedelta(days=1)

# Calcular el primer día del año, 2 años atrás
default_min_date = datetime.datetime(
    default_max_date.year - 2, 1, 1, tzinfo=pytz.timezone("America/Guatemala")
)

# Set date parameters directly instead of using widgets
min_date_str = default_min_date.strftime("%Y-%m-%d")
max_date_str = default_max_date.strftime("%Y-%m-%d")

print(f"Procesando historico desde: {min_date_str} a {max_date_str}")
# LECTURA
movimientos_giro_envase_clientes_all_table = f"commercial_prd.giro_envase_public.movimientos_giro_envase_clientes_all"
# LECTURA (ESCRITOS PREVIAMENTE EN EL ETL)
mdi_facturacion_historico_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_historico_mensual"
mdi_regalias_volumen_desplazado_historico_table = f"commercial_{conf.env}.cliente_private.mdi_regalias_volumen_desplazado_historico"
mdi_frio_perfecto_historico_table = f"commercial_{conf.env}.cliente_private.mdi_frio_perfecto_historico"
mdi_pedido_sugerido_facturacion_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_facturacion_mensual"
mdi_pedido_sugerido_facturacion_digital_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_facturacion_digital_mensual"
mdi_pedido_sugerido_pedidos_con_compra_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_pedidos_con_compra_mensual"
mdi_pedido_sugerido_materiales_con_compra_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_materiales_con_compra_mensual"
mdi_pedido_sugerido_pedidos_mostrados_y_con_compra_digital_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_pedidos_mostrados_y_con_compra_digital"
mdi_pedido_sugerido_pedidos_mostrados_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_pedidos_mostrados_mensual"
mdi_pedido_sugerido_materiales_mostrados_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_pedido_sugerido_materiales_mostrados_mensual"
mdi_facturacion_portafolio_table = f"commercial_{conf.env}.cliente_private.mdi_facturacion_portafolio"
mdi_derivaciones_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_derivaciones_mensual"
mdi_efectividad_atencion_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_efectividad_atencion_mensual"
mdi_trade_spend_historico_table = f"commercial_{conf.env}.cliente_private.mdi_trade_spend_historico"
mdi_pepsichat_table = f"commercial_{conf.env}.cliente_private.mdi_pepsichat"
mdi_lealtad_table = f"commercial_{conf.env}.cliente_private.mdi_lealtad"
# ESCRITURA
maestro_indicadores_historico_table = f"commercial_{conf.env}.cliente_public.maestro_indicadores_historico"

# COMMAND ----------

# se crea un maestro de meses para hacer un producto cartesiano contra clientes y contar para cada cliente con una aparición en
# cada mes independientemente si vendio o no, esto porque en facturacion no aparece el cliente si no vendio en el periodo mencionado
# contar con valores en 0 para esos meses puede ser de ayuda para identificar clientes compra 0 que no tienen peticion de borrado
# y tienen una frecuencia asignada

# Optimización: Usar PySpark en lugar de SQL
maestro_meses = (
    spark.table(calendario_table)
    .filter(F.col("fecha_dt").between(min_date_str, max_date_str))
    .select("periodo_mes_dt")
    .distinct()
    .orderBy("periodo_mes_dt")
)

# COMMAND ----------

# Crear lista de sociedades basado en el archivo de parametros
LISTA_SOCIEDADES_COMERCIAL = [str(soc) for soc in conf.lista_sociedades_comercial]

# COMMAND ----------

# crear el dataframe de clientes con las combinaciones de meses del periodo definido

# Optimización: Usar PySpark en lugar de SQL y optimizar tipos de datos
clientes_df = (
    spark.table(maestro_clientes_table)
    .filter(F.col("sociedad_de_ventas_id").isin(LISTA_SOCIEDADES_COMERCIAL))
    # Seleccionar solo las columnas necesarias y optimizar tipos de datos
    .select(
        F.col("cliente_id"),
        F.col("pais_cd"),
        F.col("sociedad_de_ventas_id").cast("string"),
        F.col("region_comercial_id").cast("string"),
        F.col("region_comercial_txt"),
        F.col("oficina_de_ventas_id").cast("string"),
        F.col("oficina_de_ventas_txt"),
        F.col("ruta_supervisor_id").cast("string"),
        F.col("ruta_supervisor_txt"),
        F.col("ruta_id").cast("string"),
        F.col("plan_visitas_frecuencia_cd"),
        F.col("estrellas_txt"),
        F.col("peticion_borrado_central_flag").cast("boolean"),
        F.col("canal_cd")
    )
    # Optimización: Repartición antes del crossJoin para mejor distribución
    .repartition(200)
    .crossJoin(maestro_meses)
    .cache()
)

# COMMAND ----------

# Se crea una lista de los indicadores que existen en facturacion para iterar sobre ellos en el calculo de anio anteior y promedio ultimos tres meses

LISTA_INDICADORES_FACTURACION_SIMPLES = [
    "cajas_fisicas",
    "cajas_fisicas_digital",
    "cajas_fisicas_no_digital",
    "facturacion_neta_sin_impuesto",
    "facturacion_neta_sin_impuesto_digital",
    "facturacion_neta_sin_impuesto_no_digital",
    "pedidos",
    "pedidos_digital",
    "pedidos_no_digital",
    "entregas",
    "entregas_digital",
    "entregas_no_digital",
    "materiales_distintos",
    "materiales_distintos_digital",
    "materiales_distintos_no_digital"
]

LISTA_INDICADORES_REGALIAS_DESPLAZADO_SIMPLES = [
    "cajas_fisicas_desplazadas",
    "cajas_fisicas_regalias",
    "cajas_fisicas_bonificacion",
    "cajas_fisicas_promocion",
    "cajas_fisicas_cortesia",
]

LISTA_INDICADORES_FACTURACION_COMPUESTOS = dict(conf.lista_indicadores_facturacion_compuestos)

# COMMAND ----------

# se crea una diccionario sobre el cual se iterara para obtener los porcentajes de lo digital y no digital vs el total para los indicadores de basicos de facturacion 
# se crea de esta forma para en cada iteracion poder utilizar el valor digital/no digital y al mismo tiempo el total

LISTA_INDICADORES_PORCENTAJES = {
    "porcentaje_cajas_fisicas_digital_val": ("cajas_fisicas_digital_val", "cajas_fisicas_val"),
    "porcentaje_cajas_fisicas_no_digital_val": ("cajas_fisicas_no_digital_val", "cajas_fisicas_val"),
    "porcentaje_facturacion_neta_sin_impuesto_digital_val": ("facturacion_neta_sin_impuesto_digital_val", "facturacion_neta_sin_impuesto_val"),
    "porcentaje_facturacion_neta_sin_impuesto_no_digital_val": ("facturacion_neta_sin_impuesto_no_digital_val", "facturacion_neta_sin_impuesto_val"),
    "porcentaje_pedidos_digital_val": ("pedidos_digital_val", "pedidos_val"),
    "porcentaje_pedidos_no_digital_val": ("pedidos_no_digital_val", "pedidos_val"),
    }

# COMMAND ----------

# se genera un cross join que sera usado solo en la parte de facturacion para que abarque el total de fechas posibles y no solo los
# ultimos dos años como se trabaja el cross join general que se usa para el resultado final
# En el notebook se usa desde 2019-01-01 hasta la fecha actual

# Optimización: Usar PySpark en lugar de SQL y optimizar para mejor rendimiento
# Primero, crear y cachear el DataFrame de fechas para reutilizarlo
fechas_historicas_df = (
    spark.table(calendario_table)
    .filter(F.col("fecha_dt").between("2019-01-01", max_date_str))
    .select("periodo_mes_dt")
    .distinct()
    .cache()
)

# Luego, crear el DataFrame de clientes con optimización de tipos
clientes_ids_df = (
    spark.table(maestro_clientes_table)
    .filter(F.col("sociedad_de_ventas_id").isin(LISTA_SOCIEDADES_COMERCIAL))
    .select(F.col("cliente_id"))
    # Repartición para mejor distribución antes del crossJoin
    .repartition(200)
)

# Finalmente, realizar el crossJoin y cachear el resultado para reutilizarlo
clientes_fact_df = (
    clientes_ids_df
    .crossJoin(fechas_historicas_df)
    .cache()
)

# COMMAND ----------

# Generar dataframe de facturacion con los indicadores de diferentes rangos de tiempos

# Optimización: Usar PySpark en lugar de SQL y optimizar window functions
# Definir las ventanas una sola vez para reutilizarlas
window_aa = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-12, -12)
window_u3m = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-3, -1)
window_u12m = Window.partitionBy("cliente_id").orderBy("periodo_mes_dt").rowsBetween(-12, -1)

# Unir con la tabla de facturación y aplicar transformaciones
facturacion_base_df = (
    clientes_fact_df.join(
        spark.table(mdi_facturacion_historico_mensual_table),
        on=["cliente_id", "periodo_mes_dt"],
        how="left",
    )
    .fillna(0)
)

# Calcular porcentajes
facturacion_porcentajes_df = facturacion_base_df.select(
    "*",
    *(
        (F.col(numerador) / F.col(denominador) * 100).alias(indicador)
        for indicador, (numerador, denominador) in LISTA_INDICADORES_PORCENTAJES.items()
    )
)

# Aplicar window functions de manera más eficiente
facturacion_df = facturacion_porcentajes_df.select(
    "*",
    # Indicadores simples - año anterior
    *[
        F.sum(F.col(f"{indicador}_val")).over(window_aa).alias(f"{indicador}_aa_val")
        for indicador in LISTA_INDICADORES_FACTURACION_SIMPLES
    ],
    # Indicadores compuestos - año anterior
    *[
        (F.sum(F.col(numerador)).over(window_aa) / 
         F.sum(F.col(denominador)).over(window_aa)).alias(f"{indicador}_aa_val")
        for indicador, (numerador, denominador) in LISTA_INDICADORES_FACTURACION_COMPUESTOS.items()
    ],
    # Indicadores simples - promedio últimos 3 meses
    *[
        (F.sum(F.col(f"{indicador}_val")).over(window_u3m) / 3).alias(f"{indicador}_prom_u3m_val")
        for indicador in LISTA_INDICADORES_FACTURACION_SIMPLES
    ],
    # Indicadores compuestos - promedio últimos 3 meses
    *[
        (F.sum(F.col(numerador)).over(window_u3m) / 
         F.sum(F.col(denominador)).over(window_u3m)).alias(f"{indicador}_prom_u3m_val")
        for indicador, (numerador, denominador) in LISTA_INDICADORES_FACTURACION_COMPUESTOS.items()
    ],
    # Indicadores simples - promedio últimos 12 meses
    *[
        (F.sum(F.col(f"{indicador}_val")).over(window_u12m) / 12).alias(f"{indicador}_prom_u12m_val")
        for indicador in LISTA_INDICADORES_FACTURACION_SIMPLES
    ],
    # Indicadores compuestos - promedio últimos 12 meses
    *[
        (F.sum(F.col(numerador)).over(window_u12m) / 
         F.sum(F.col(denominador)).over(window_u12m)).alias(f"{indicador}_prom_u12m_val")
        for indicador, (numerador, denominador) in LISTA_INDICADORES_FACTURACION_COMPUESTOS.items()
    ]
).drop("conteo_materiales", "conteo_materiales_digital", "conteo_materiales_no_digital")

# COMMAND ----------

# Generar dataframe de regalias y volumen desplazado con los indicadores de diferentes rangos de tiempos

# Optimización: Usar PySpark en lugar de SQL y reutilizar las ventanas definidas anteriormente
# Las ventanas window_aa, window_u3m y window_u12m ya están definidas arriba

# Unir con la tabla de regalías y volumen desplazado
regalias_base_df = (
    clientes_fact_df.join(
        spark.table(mdi_regalias_volumen_desplazado_historico_table),
        on=["cliente_id", "periodo_mes_dt"],
        how="left",
    )
    .fillna(0)
)

# Aplicar window functions de manera más eficiente
regalias_volumen_desplazado_df = regalias_base_df.select(
    "*",
    # Indicadores simples - año anterior
    *[
        F.sum(F.col(f"{indicador}_val")).over(window_aa).alias(f"{indicador}_aa_val")
        for indicador in LISTA_INDICADORES_REGALIAS_DESPLAZADO_SIMPLES
    ],
    # Indicadores simples - promedio últimos 3 meses
    *[
        (F.sum(F.col(f"{indicador}_val")).over(window_u3m) / 3).alias(f"{indicador}_prom_u3m_val")
        for indicador in LISTA_INDICADORES_REGALIAS_DESPLAZADO_SIMPLES
    ],
    # Indicadores simples - promedio últimos 12 meses
    *[
        (F.sum(F.col(f"{indicador}_val")).over(window_u12m) / 12).alias(f"{indicador}_prom_u12m_val")
        for indicador in LISTA_INDICADORES_REGALIAS_DESPLAZADO_SIMPLES
    ]
)

# COMMAND ----------

# Función para obtener el esquema de una tabla y seleccionar solo las columnas necesarias
def get_schema_columns(table_name):
    """Obtiene el esquema de una tabla y devuelve las columnas necesarias para el join"""
    schema = spark.table(table_name).schema
    # Siempre necesitamos cliente_id y periodo_mes_dt para los joins
    required_columns = ["cliente_id", "periodo_mes_dt"]
    # Añadir todas las demás columnas que no sean de sistema
    other_columns = [field.name for field in schema.fields 
                    if field.name not in required_columns 
                    and not field.name.startswith("_")]
    return required_columns + other_columns

# importar dataframe de frio perfecto con optimización de columnas
frio_perfecto_df = (
    spark.table(mdi_frio_perfecto_historico_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_frio_perfecto_historico_table))
    .repartition(50, "cliente_id")  # Optimizar particionamiento
)

# COMMAND ----------

# importar dataframe de indicadores de facturacion pedido sugerido digital y no digital
facturacion_ps_df = (
    spark.table(mdi_pedido_sugerido_facturacion_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_facturacion_mensual_table))
)
facturacion_ps_digital_df = (
    spark.table(mdi_pedido_sugerido_facturacion_digital_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_facturacion_digital_mensual_table))
)

# COMMAND ----------

# importar dataframe de indicadores pedidos y materiales pedido sugerido digital y no digital
pedidos_ps_df = (
    spark.table(mdi_pedido_sugerido_pedidos_con_compra_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_pedidos_con_compra_mensual_table))
)
materiales_ps_df = (
    spark.table(mdi_pedido_sugerido_materiales_con_compra_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_materiales_con_compra_mensual_table))
)
pedidos_ps_digital_df = (
    spark.table(mdi_pedido_sugerido_pedidos_mostrados_y_con_compra_digital_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_pedidos_mostrados_y_con_compra_digital_table))
)

# COMMAND ----------

# importar dataframe de logs pedidos y materiales pedido sugerido
logs_pedidos_ps_df = (
    spark.table(mdi_pedido_sugerido_pedidos_mostrados_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_pedidos_mostrados_mensual_table))
)
logs_materiales_ps_df = (
    spark.table(mdi_pedido_sugerido_materiales_mostrados_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pedido_sugerido_materiales_mostrados_mensual_table))
)

# COMMAND ----------

# Importar facturacion portafolio
df_facturacion_portafolio = (
    spark.table(mdi_facturacion_portafolio_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_facturacion_portafolio_table))
)

# Importar derivaciones
df_derivaciones = (
    spark.table(mdi_derivaciones_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_derivaciones_mensual_table))
)

# COMMAND ----------

# Importar datos de giro con optimización de columnas
df_giro_envase = (
    spark.table(movimientos_giro_envase_clientes_all_table)
    .filter(F.to_date(F.date_trunc("MM", F.col("fecha_dt"))).between(min_date_str, max_date_str))
    # Seleccionar solo las columnas necesarias antes del groupBy para reducir memoria
    .select(
        F.col("cliente_id"),
        F.to_date(F.date_trunc("MM", F.col("fecha_dt"))).alias("periodo_mes_dt"),
        F.col("categoria_empaque_txt"),
        F.col("material_tamanio_txt"),
        F.col("unidades_equivalentes_val"),
        F.col("unidades_equivalentes_acum_val"),
        F.col("unidades_equivalentes_ytd_val"),
        F.col("cajas_fisicas_val"),
        F.col("cajas_fisicas_U3M_val"),
        F.col("cajas_fisicas_ytd_val"),
        F.col("promedio_cajas_fisicas_U3M_moviles_val"),
        F.col("giro_mensual_val"),
        F.col("giro_estable_val"),
        F.col("ociosidad_ultimo_mes_val"),
        F.col("ociosidad_U3M_val"),
        F.col("semaforo_giro_mensual_flag"),
        F.col("pda_giro_mensual_txt"),
        F.col("color_giro_mensual_txt"),
        F.col("semaforo_giro_estable_flag"),
        F.col("pda_giro_estable_txt"),
        F.col("color_giro_estable_txt")
    )
    .groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        F.collect_list(
            F.struct(
                F.col("categoria_empaque_txt"),
                F.col("material_tamanio_txt"),
                F.col("unidades_equivalentes_val"),
                F.col("unidades_equivalentes_acum_val"),
                F.col("unidades_equivalentes_ytd_val"),
                F.col("cajas_fisicas_val"),
                F.col("cajas_fisicas_U3M_val"),
                F.col("cajas_fisicas_ytd_val"),
                F.col("promedio_cajas_fisicas_U3M_moviles_val"),
                F.col("giro_mensual_val"),
                F.col("giro_estable_val"),
                F.col("ociosidad_ultimo_mes_val"),
                F.col("ociosidad_U3M_val"),
                F.col("semaforo_giro_mensual_flag"),
                F.col("pda_giro_mensual_txt"),
                F.col("color_giro_mensual_txt"),
                F.col("semaforo_giro_estable_flag"),
                F.col("pda_giro_estable_txt"),
                F.col("color_giro_estable_txt")
            )
        ).alias("detalle_giro_envase_txt")
    )
)

# COMMAND ----------

# cargar dataframe de visitas y compras y generar los campos de efectividades de visita, compra y atencion
efectividad_atencion_df = (
    spark.table(mdi_efectividad_atencion_mensual_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_efectividad_atencion_mensual_table))
)

# COMMAND ----------

# importar dataframe de trade spend
trade_spend_df = (
    spark.table(mdi_trade_spend_historico_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_trade_spend_historico_table))
)

# COMMAND ----------

# Optimización: Usar PySpark en lugar de SQL con selección de columnas
pepsichat_df = (
    spark.table(mdi_pepsichat_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_pepsichat_table))
)
lealtad_df = (
    spark.table(mdi_lealtad_table)
    .filter(F.col("periodo_mes_dt").between(min_date_str, max_date_str))
    .select(*get_schema_columns(mdi_lealtad_table))
)

# COMMAND ----------

# unir dataframe que cuenta con las combinaciones de cada cliente para cada mes en los dos años anteriores y el actual con el dataframe 
# generado de indicadores de cada dominio

# IMPORTANTE: Unir en esta parte solo indicadore para los cuales hace sentido un redondeo o sustituir en una columna numerica un Null con 0
# ya que esto se hace mas adelante, de lo contrario unir el dataframe luego de esa parte

# Optimización: Usar broadcast joins para DataFrames pequeños y repartición para los grandes
# Primero, cachear el DataFrame principal para reutilizarlo en múltiples joins
clientes_df_cached = clientes_df.cache()

# Calcular tamaños aproximados de DataFrames para decidir cuáles hacer broadcast
# Nota: Los DataFrames más pequeños (menos de 10GB) son buenos candidatos para broadcast

# Optimización: Agrupar joins similares para reducir etapas de shuffle
maestro_indicadores_historico_df = (
    clientes_df_cached
    # Joins con DataFrames grandes - usar repartición
    .join(facturacion_df.repartition(F.col("cliente_id")), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(regalias_volumen_desplazado_df.repartition(F.col("cliente_id")), on=["cliente_id", "periodo_mes_dt"], how="left")

    # Joins con DataFrames medianos - usar repartición pero con menos particiones
    .join(F.broadcast(frio_perfecto_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(efectividad_atencion_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(df_giro_envase), on=["cliente_id", "periodo_mes_dt"], how="left")

    # Joins con DataFrames pequeños - usar broadcast join
    .join(F.broadcast(facturacion_ps_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(facturacion_ps_digital_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(logs_pedidos_ps_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(logs_materiales_ps_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(pedidos_ps_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(pedidos_ps_digital_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(materiales_ps_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(pepsichat_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(lealtad_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(df_facturacion_portafolio), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(trade_spend_df), on=["cliente_id", "periodo_mes_dt"], how="left")
    .join(F.broadcast(df_derivaciones), on=["cliente_id", "periodo_mes_dt"], how="left")

    # Repartición final para balancear la carga
    .repartition(200, F.col("cliente_id"))
    .cache()
)

# COMMAND ----------

# creamos diccionario de las columnas nuevas a generar basados en los valores absolutos de pedido sugerido

LISTA_INDICADORES_PS_COMPUESTOS = {
    "adherencia_digital_val": ("pedidos_con_compra_ps_digital_val", "pedidos_mostrados_ps_digital_val"),
    "adherencia_no_digital_val": ("pedidos_con_compra_ps_no_digital_val", "pedidos_mostrados_ps_no_digital_val"),
    "adherencia_compra_minima_dos_etiquetas_no_digital_val": ("pedidos_con_compra_minima_ps_dos_etiquetas_no_digital_val", "pedidos_mostrados_ps_no_digital_val"),
    "conversion_no_digital_val": ("materiales_con_compra_ps_no_digital_val", "materiales_mostrados_ps_no_digital_val"),
    "conversion_compra_minima_no_digital_val": ("materiales_con_compra_minima_ps_no_digital_val", "materiales_mostrados_ps_no_digital_val"),
}

# COMMAND ----------

# para los indicadores de pedido sugerido los calculos se realizaran posterior a la union de todos los dataframes ya que depende de 4 de estos.

maestro_indicadores_historico_df = maestro_indicadores_historico_df.selectExpr(
    "*",
    *(
        f"({numerador} / {denominador}) * 100 AS {indicador}"
        for indicador, (numerador, denominador) in LISTA_INDICADORES_PS_COMPUESTOS.items()
    ),
)

# COMMAND ----------

# se crea la lista de campos sobre los cuales se aplicara algun tratamiento

columnas_porcentajes = list(LISTA_INDICADORES_PORCENTAJES.keys())

columnas_decimales = [
    columna
    for columna, tipo_datos in maestro_indicadores_historico_df.dtypes
    if ("double" in tipo_datos or "float" in tipo_datos) and "array" not in tipo_datos
]

columnas_numericas = [
    columna
    for columna, tipo_datos in maestro_indicadores_historico_df.dtypes
    if ("double" in tipo_datos or "float" in tipo_datos or "int" in tipo_datos or "bigint" in tipo_datos or "long" in tipo_datos) and "array" not in tipo_datos
]

# COMMAND ----------

# se trunca a 100% los indicadores de facturacion
# sobre los campos con decimales se hace un redondeo a 2 cifras
# sobre todos los campos numericos se completan todos los campos nulos con 0

maestro_indicadores_historico_df = (
    maestro_indicadores_historico_df.select(
        *[
            F.when(F.col(columna) > 100, 100).otherwise(F.col(columna)).alias(columna)
            if columna in columnas_porcentajes
            else columna
            for columna in maestro_indicadores_historico_df.columns
        ]
    )
    .select(
        *[
            F.round(columna, 2).alias(columna) if columna in columnas_decimales else columna
            for columna in maestro_indicadores_historico_df.columns
        ]
    )
    .fillna(0, subset=columnas_numericas)
    .cache()
)

# COMMAND ----------

# Guardar la tabla usando write_to_datalake
table_full_name = maestro_indicadores_historico_table

# Filtrar explícitamente para asegurar que solo se incluyan datos dentro del rango de fechas especificado
maestro_indicadores_historico_df = maestro_indicadores_historico_df.filter(
    F.col("periodo_mes_dt").between(min_date_str, max_date_str)
)

write_to_datalake(
    maestro_indicadores_historico_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .format("delta")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"periodo_mes_dt BETWEEN '{min_date_str}' AND '{max_date_str}'")
        .option("overwriteSchema", "true")
        # Optimización: Configurar propiedades de Delta para mejor rendimiento
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
    ),
    full_table_name=table_full_name,
    full_table_path=resolve_full_table_path(table_full_name),
)

# COMMAND ----------

# Liberar memoria de los DataFrames cacheados
# Liberar en orden inverso a como fueron creados para maximizar la eficiencia de memoria
maestro_indicadores_historico_df.unpersist()
clientes_df_cached.unpersist()
clientes_df.unpersist()
fechas_historicas_df.unpersist()
clientes_fact_df.unpersist()

# Liberar también los DataFrames intermedios que fueron cacheados implícitamente
spark.catalog.clearCache()  # Liberar cualquier otro DataFrame cacheado

# COMMAND ----------

# Update liquid clustering in the table (if it already exists it's fine)
spark.sql(f"ALTER TABLE {table_full_name} CLUSTER BY (periodo_mes_dt, cliente_id);")

# COMMAND ----------

# Run an optimize to make sure the data is well organized on the table
spark.sql(f"OPTIMIZE {table_full_name}")

# COMMAND ----------

# Agregar los pasos para creacion de vista RLS

CLIENTE_UNIFICADO_RLS_VIEW_NAME = f"silver_prd.cbc_master_rls.maestro_clientes_unicos_rls"
MAESTRO_INDICADORES_HISTORICO_RLS_VIEW_NAME = f"commercial_{conf.env}.cliente_public_rls.maestro_indicadores_historico_rls"

view_ddl = f"""
    CREATE OR REPLACE VIEW {MAESTRO_INDICADORES_HISTORICO_RLS_VIEW_NAME} AS (
    SELECT mdih.* FROM commercial_{conf.env}.cliente_public.maestro_indicadores_historico mdih
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    )
"""
spark.sql(view_ddl)
