# Databricks notebook source
# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor
import datetime
import pyspark.sql.functions as F
from pyspark.sql.types import DateType, StringType
import pytz
import time

from src.utils.time_series import create_rolling_features

from dateutil.relativedelta import relativedelta
from src.project import task_init
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# COMMAND ----------

spark,_, conf,_ = task_init()

# COMMAND ----------

# Declaración de tablas
# LECTURA
maestro_derivaciones_table = "commercial_prd.ruta100_public.maestro_derivaciones_ejecutadas"
maestro_facturacion_table = f"silver_prd.cbc_master.maestro_facturacion_latest"
calendario_table = f"commercial_prd.calendario_public.calendario"
# ESCRITURA
mdi_derivaciones_mensual_table = f"commercial_{conf.env}.cliente_private.mdi_derivaciones_mensual"
mdi_derivaciones_diario_table = f"commercial_{conf.env}.cliente_private.mdi_derivaciones_diario"

# COMMAND ----------

MESES_DEL_PASADO_A_PROCESAR = 3
MESES_DEL_PASADO_ROLLING = 6

default_max_date = datetime.datetime.now(
    pytz.timezone("America/Guatemala")
) - relativedelta(days=1)

default_min_date = (
    default_max_date - relativedelta(months=MESES_DEL_PASADO_A_PROCESAR)
).replace(day=1)

# Set date parameters directly instead of using widgets
min_date_str = default_min_date.strftime("%Y-%m-%d")
max_date_str = default_max_date.strftime("%Y-%m-%d")

min_date_rolling_str = (
    datetime.datetime.strptime(min_date_str, "%Y-%m-%d")
    - relativedelta(months=MESES_DEL_PASADO_ROLLING)
).strftime("%Y-%m-%d")

print(f"Procesando historico desde: {min_date_str} a {max_date_str}")
print(f"Rolling desde: {min_date_rolling_str}")

# COMMAND ----------

# Crear lista de motivos de pedido telsell y pepsichat basado en el archivo de parametros 'params_mdi.yml'

MOTIVOS_DERIVACION_TELSELL = [str(soc) for soc in conf.lista_motivos_telsell_derivacion]
MOTIVOS_DERIVACION_PEPSICHAT = str(conf.lista_motivos_pepsichat_derivacion[0])
MOTIVOS_DERIVACION = [
    str(motivo) for motivo in (
        (conf.lista_motivos_telsell_derivacion or []) +
        (conf.lista_motivos_pepsichat_derivacion or [])
    )
]


date_format = "yyyy-MM-dd"

# COMMAND ----------

# Leer Maestro Derivaciones para obtener el numero de derivaciones por cliente y dia
# Optimización: Seleccionar solo las columnas necesarias y aplicar filtros temprano

maestro_derivaciones_df = (
    spark.table(maestro_derivaciones_table)
    .filter(F.col("fecha_dt").between(min_date_rolling_str, max_date_str))
    .select(
        "cliente_id",
        "fecha_dt",
        F.date_trunc("month", F.col("fecha_dt")).alias("periodo_mes_dt"),
        "pais_cd",
        F.lower(F.col("status_txt")).alias("status_txt"),
        F.when(F.col("canal_destino_cd") == "WEBVIEW", "telsell")
        .when(F.col("canal_destino_cd") == "YALO", "pepsichat")
        .alias("canal_destino_txt"),
        F.when(F.col("tag_derivacion_txt").like("cliente_no_visitado_%"), "no_visitado")
        .when(
            F.col("tag_derivacion_txt").like("cliente_face_digital_%"), "face_digital"
        )
        .otherwise("visitado")
        .alias("derivacion_tipo_txt"),
    )
)

# COMMAND ----------

# Leer Maestro Facturacion para obtener el numero de pedidos por cliente y dia
# Optimización: Usar PySpark en lugar de SQL, aplicar filtros temprano

maestro_facturacion_base = (
    spark.table(maestro_facturacion_table)
    .filter(
        F.col("fecha_pedido_dt").between(min_date_rolling_str, max_date_str)
        & (F.col("rechazado_cd") == 0)
        & (F.col("facturacion_neta_sin_impuesto_val") > 0)
        & F.col("motivo_pedido_cd").isin([str(motivo) for motivo in MOTIVOS_DERIVACION])
    )
    .select(
        "cliente_id",
        F.col("fecha_pedido_dt").alias("fecha_dt"),
        F.date_format(F.col("fecha_pedido_dt"), "yyyy-MM-01").alias("periodo_mes_dt"),
        "motivo_pedido_cd",
        "facturacion_neta_sin_impuesto_val",
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Usar funciones nativas en lugar de SQL para agregaciones
maestro_facturacion_explosionado_df = (
    maestro_facturacion_base.groupBy("cliente_id", "fecha_dt", "periodo_mes_dt")
    .agg(
        F.countDistinct(
            F.when(
                F.col("motivo_pedido_cd").isin([str(motivo) for motivo in MOTIVOS_DERIVACION_TELSELL]),
                F.col("cliente_id"),
            )
        ).alias("pedidos_derivacion_telsell_val"),
        F.countDistinct(
            F.when(
                F.col("motivo_pedido_cd") == MOTIVOS_DERIVACION_PEPSICHAT,
                F.col("cliente_id"),
            )
        ).alias("pedidos_derivacion_pepsichat_val"),
        F.countDistinct(
            F.when(
                F.col("motivo_pedido_cd").isin([str(motivo) for motivo in MOTIVOS_DERIVACION]), F.col("cliente_id")
            )
        ).alias("total_pedidos_derivacion_val"),
        F.round(
            F.sum(
                F.when(
                    F.col("motivo_pedido_cd").isin([str(motivo) for motivo in MOTIVOS_DERIVACION_TELSELL]),
                    F.col("facturacion_neta_sin_impuesto_val"),
                )
            ),
            2,
        ).alias("facturacion_neta_sin_impuesto_telsell_derivacion_val"),
        F.round(
            F.sum(
                F.when(
                    F.col("motivo_pedido_cd") == MOTIVOS_DERIVACION_PEPSICHAT,
                    F.col("facturacion_neta_sin_impuesto_val"),
                )
            ),
            2,
        ).alias("facturacion_neta_sin_impuesto_pepsichat_derivacion_val"),
    )
    .na.fill(0)
)

# COMMAND ----------

# Optimización: Seleccionar solo columnas necesarias y aplicar filtros temprano
calendario_df = (
    spark.table(calendario_table)
    .filter(F.col("fecha_dt").between(min_date_rolling_str, max_date_str))
    .select("fecha_dt", "periodo_mes_dt")
    .distinct()
)

# Optimización: Extraer clientes únicos una sola vez y reutilizar
clientes_unicos = maestro_derivaciones_df.select("cliente_id").distinct()

# Optimización: Usar broadcast join para pequeñas tablas
calendario_clientes_df = calendario_df.crossJoin(F.broadcast(clientes_unicos))

# COMMAND ----------

periodo_cols = ["periodo_mes_dt", "fecha_dt"]

# COMMAND ----------

# Facturación
# ---------------------------------------------------------- #
# Optimización: Repartición por clave de join

maestro_facturacion_procesado_df = (
    maestro_facturacion_explosionado_df.groupBy("cliente_id", *periodo_cols)
    .agg(
        F.sum("pedidos_derivacion_telsell_val").alias("pedidos_derivacion_telsell_val"),
        F.sum("pedidos_derivacion_pepsichat_val").alias(
            "pedidos_derivacion_pepsichat_val"
        ),
        F.sum("total_pedidos_derivacion_val").alias("total_pedidos_derivacion_val"),
        F.sum("facturacion_neta_sin_impuesto_telsell_derivacion_val").alias(
            "facturacion_neta_sin_impuesto_telsell_derivacion_val"
        ),
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Seleccionar solo columnas necesarias antes del join
calendario_clientes_select = calendario_clientes_df.select(
    "cliente_id", *periodo_cols
).distinct()

maestro_facturacion_procesado_df = calendario_clientes_select.join(
    maestro_facturacion_procesado_df, ["cliente_id", *periodo_cols], "left"
).na.fill(0)

# Optimización: Repartición por clave de agrupación
maestro_facturacion_procesado_mensual_df = (
    maestro_facturacion_procesado_df.groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        F.sum("facturacion_neta_sin_impuesto_telsell_derivacion_val").alias(
            "facturacion_neta_sin_impuesto_telsell_derivacion_val"
        ),
        F.sum("pedidos_derivacion_telsell_val").alias("pedidos_derivacion_telsell_val"),
        F.sum("pedidos_derivacion_pepsichat_val").alias(
            "pedidos_derivacion_pepsichat_val"
        ),
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear solo DataFrames que se reutilizan múltiples veces
maestro_facturacion_procesado_df.cache()
maestro_facturacion_procesado_mensual_df.cache()

# COMMAND ----------

# Status
# ---------------------------------------------------------- #
# Optimización: Repartición por clave de agrupación

maestro_derivaciones_procesado_df = (
    maestro_derivaciones_df.withColumn(
        "status_txt", F.concat(F.lit("status_"), F.col("status_txt"))
    )
    .groupBy("cliente_id", *periodo_cols)
    .pivot("status_txt")
    .agg(F.count(F.lit(1)))
    .na.fill(0)
    .repartition(F.col("cliente_id"))
)

maestro_derivaciones_procesado_df = calendario_clientes_select.join(
    maestro_derivaciones_procesado_df, ["cliente_id", *periodo_cols], "left"
).na.fill(0)

# Optimización: Usar una lista de comprensión para renombrar columnas
status_columns = [
    col
    for col in maestro_derivaciones_procesado_df.columns
    if col not in ["cliente_id", *periodo_cols]
]
for col in status_columns:
    maestro_derivaciones_procesado_df = (
        maestro_derivaciones_procesado_df.withColumnRenamed(col, col + "_val")
    )

# Optimización: Repartición por clave de agrupación
maestro_derivaciones_procesado_mensual_df = (
    maestro_derivaciones_procesado_df.groupBy("cliente_id", "periodo_mes_dt")
    .agg(
        F.sum("status_do_not_purchase_val").alias("status_do_not_purchase_val"),
        F.sum("status_purchase_val").alias("status_purchase_val"),
        F.sum("status_not_contacted_val").alias("status_not_contacted_val"),
        F.sum("status_wrong_number_val").alias("status_wrong_number_val"),
    )
    .repartition(F.col("cliente_id"))
)

# Optimización: Cachear solo DataFrames que se reutilizan múltiples veces
maestro_derivaciones_procesado_df.cache()
maestro_derivaciones_procesado_mensual_df.cache()

# COMMAND ----------

# Facturación Diario
# ---------------------------------------------------------- #

maestro_facturacion_telsell_ultimas_dias_df = create_rolling_features(
    maestro_facturacion_procesado_df,
    [
        "facturacion_neta_sin_impuesto_telsell_derivacion_val",
        "pedidos_derivacion_telsell_val",
    ],
    ["sum"],
    [7, 14, 30],
    ["cliente_id", "fecha_dt"],
    "cliente_id",
    "fecha_dt",
    "d",
)

# Facturación Mensual
# ---------------------------------------------------------- #

maestro_facturacion_telsell_compras_meses_df = create_rolling_features(
    maestro_facturacion_procesado_mensual_df,
    [
        "facturacion_neta_sin_impuesto_telsell_derivacion_val",
        "pedidos_derivacion_telsell_val",
    ],
    ["sum"],
    [3],
    ["cliente_id", "periodo_mes_dt"],
    "cliente_id",
    "periodo_mes_dt",
    "m",
)

# COMMAND ----------

# Status Diario
# ---------------------------------------------------------- #

maestro_derivacion_telsell_ultimas_dias_df = create_rolling_features(
    maestro_derivaciones_procesado_df,
    [
        "status_do_not_purchase_val",
        "status_not_contacted_val",
        "status_purchase_val",
        "status_wrong_number_val",
    ],
    ["sum"],
    [7, 14, 30],
    ["cliente_id", "fecha_dt"],
    "cliente_id",
    "fecha_dt",
    "d",
)

# Status Mensual
# ---------------------------------------------------------- #

maestro_derivacion_telsell_status_meses_df = create_rolling_features(
    maestro_derivaciones_procesado_mensual_df,
    [
        "status_do_not_purchase_val",
        "status_not_contacted_val",
        "status_purchase_val",
        "status_wrong_number_val",
    ],
    ["sum"],
    [3],
    ["cliente_id", "periodo_mes_dt"],
    "cliente_id",
    "periodo_mes_dt",
    "m",
)

# COMMAND ----------

# Derivaciones Diario
# ---------------------------------------------------------- #
# Optimización: Aplicar filtros temprano y repartición por clave de join

maestro_derivacion_facturacion_procesado_diario = (
    maestro_facturacion_telsell_ultimas_dias_df.filter(
        F.col("fecha_dt").between(min_date_str, max_date_str)
    )
    .join(
        maestro_derivacion_telsell_ultimas_dias_df.repartition(F.col("cliente_id")),
        ["cliente_id", "fecha_dt"],
        "left",
    )
    .na.fill(0)
)

# COMMAND ----------

# Derivaciones Mensual
# ---------------------------------------------------------- #
# Optimización: Aplicar filtros temprano y encadenar transformaciones

maestro_derivacion_facturacion_procesado_mensual = (
    maestro_derivaciones_procesado_mensual_df.filter(
        F.col("periodo_mes_dt").between(min_date_str, max_date_str)
    )
    .join(
        maestro_facturacion_procesado_mensual_df.repartition(F.col("cliente_id")),
        ["cliente_id", "periodo_mes_dt"],
        "left",
    )
    .join(
        maestro_derivacion_telsell_status_meses_df.repartition(F.col("cliente_id")),
        ["cliente_id", "periodo_mes_dt"],
        "left",
    )
    .join(
        maestro_facturacion_telsell_compras_meses_df.repartition(F.col("cliente_id")),
        ["cliente_id", "periodo_mes_dt"],
        "left",
    )
    .na.fill(0)
)

# COMMAND ----------

# FUNCIONES DE ESCRITURA: mensual y diario

def write_mensual():
    table_full_name = mdi_derivaciones_mensual_table
    write_to_datalake(
        maestro_derivacion_facturacion_procesado_mensual,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .format("delta")
            .partitionBy("periodo_mes_dt")
            .option(
                "replaceWhere",
                f"periodo_mes_dt >= '{min_date_str}' AND periodo_mes_dt <= '{max_date_str}'"
            )
            # Optimización: Configurar propiedades de Delta para mejor rendimiento
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
            .option("mergeSchema", "true")
            .option("overwriteSchema", "true")
        ),
        full_table_name=table_full_name,
        full_table_path=resolve_full_table_path(table_full_name),
    )

def write_diario():
    table_full_name_2 = mdi_derivaciones_diario_table
    write_to_datalake(
        maestro_derivacion_facturacion_procesado_diario,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .partitionBy("fecha_dt")
            .option(
                "replaceWhere",
                f"fecha_dt >= '{min_date_str}' AND fecha_dt <= '{max_date_str}'"
            )
            # Optimización: Configurar propiedades de Delta para mejor rendimiento
            .option("delta.autoOptimize.optimizeWrite", "true")
            .option("delta.autoOptimize.autoCompact", "true")
            .option("mergeSchema", "true")
            .option("overwriteSchema", "true")
        ),
        full_table_name=table_full_name_2,
        full_table_path=resolve_full_table_path(table_full_name_2),
    )

# COMMAND ----------

# FUNCIONES DE OPTIMIZE + ZORDER

def optimize_mensual():
    spark.sql(f"OPTIMIZE {mdi_derivaciones_mensual_table} ZORDER BY (cliente_id)")

def optimize_diario():
    spark.sql(f"OPTIMIZE {mdi_derivaciones_diario_table} ZORDER BY (cliente_id)")

# COMMAND ----------

# EJECUTAR ESCRITURAS EN PARALELO

with ThreadPoolExecutor(max_workers=2) as executor:
    future1 = executor.submit(write_mensual)
    time.sleep(3)  # Pequeño delay para evitar colisiones de delta_log/metastore
    future2 = executor.submit(write_diario)
    future1.result()
    future2.result()


# COMMAND ----------

# EJECUTAR OPTIMIZACIONES EN PARALELO

with ThreadPoolExecutor(max_workers=2) as executor:
    opt1 = executor.submit(optimize_mensual)
    opt2 = executor.submit(optimize_diario)
    opt1.result()
    opt2.result()

# COMMAND ----------

# LIMPIEZA DE CACHE PARA LIBERAR MEMORIA

maestro_facturacion_procesado_df.unpersist()
maestro_derivaciones_procesado_df.unpersist()
maestro_derivaciones_procesado_mensual_df.unpersist()
maestro_facturacion_procesado_mensual_df.unpersist()
