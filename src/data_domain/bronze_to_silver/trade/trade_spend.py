# Databricks notebook source
from src.project import task_init
import pyspark.sql.functions as F
import datetime
import pytz
from dateutil.relativedelta import relativedelta
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.connectors.datalake import write_to_datalake
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder

# COMMAND ----------
spark, dbutils, conf, docs = task_init()

# COMMAND ----------

# se parametrizan los meses hacia atras que se procesaran
# El valor que se manipula hace referencia a dias, por esto el valor minimo se ajusta al primer dia del mes de la cantidad de meses hacia atras que se indicaron
# por default esta en 2 indicando que se procesa el mes en curso y dos meses anteriores completos

MESES_DEL_PASADO_A_PROCESAR = 2

dbutils.widgets.text(
    name="min_date_str",
    defaultValue=(
        datetime.datetime.now(pytz.timezone("America/Guatemala"))
        - relativedelta(months=MESES_DEL_PASADO_A_PROCESAR)
    )
    .replace(day=1)
    .strftime("%Y-%m-%d"),
)
dbutils.widgets.text(
    name="max_date_str",
    defaultValue=datetime.datetime.now(pytz.timezone("America/Guatemala")).strftime(
        "%Y-%m-%d"
    ),
)

min_date_dt = (
    datetime.datetime.strptime(dbutils.widgets.get("min_date_str"), "%Y-%m-%d")
    .replace(day=1)
    .date()
)
min_date_str = min_date_dt.strftime("%Y-%m-%d")
max_date_str = dbutils.widgets.get("max_date_str")
max_date_dt = datetime.datetime.strptime(max_date_str, "%Y-%m-%d").date()

print(
    f"Procesando historico de facturacion y regalias de {min_date_dt} a {max_date_dt}"
)

# COMMAND ----------

# se carga la tabla de volumen desplazado filtrando los meses a procesar

facturacion_regalias_unificado_df = spark.table(
    f"commercial_{conf.env}.facturacion_public.volumen_desplazado"
).filter(F.col("fecha_factura_dt").between(min_date_dt, max_date_dt))

materiales_df = spark.table(f"silver_{conf.env}.cbc_master.maestro_materiales").select(
    F.col("material_id"),
    F.col("material_marca_cd"),
    F.col("material_tamanio_cd"),
    F.col("material_envase_cd"),
    F.col("material_marca_extension_cd"),
)
# COMMAND ----------

# Se crean las diferentes particiones que se usaran luego en el calculo de los precios, segun se definieron con el equipo de RGM regional
# NOTA: Luego de revisiones se dejara solo la ultima evaluacion de precios segun solicitud de RGM regional para que proceso sea mas simple y se parezca mas al valor
# actual generado en el PBI. Segun se hablo con ellos, lo correspondinete a estos precios extra se dejara solo comentado para no perder la logica por algun cambio
# futuro que se desee hacer

LISTA_PARTICIONES_PRECIOS = {
    # "cliente_material_dia": "cliente_id, material_id, fecha_factura_dt",
    # "cliente_material_mes": "cliente_id, material_id, periodo_mes_dt",
    # "ruta_material_dia": "ruta_id, material_id, fecha_factura_dt",
    # "ruta_material_mes": "ruta_id, material_id, periodo_mes_dt",
    # "oficina_material_dia": "oficina_de_ventas_id, material_id, fecha_factura_dt",
    # "oficina_material_mes": "oficina_de_ventas_id, material_id, periodo_mes_dt",
    # "oficina_marca_tamanio_envase_extension_dia": "oficina_de_ventas_id, material_marca_cd, material_tamanio_cd, material_envase_cd, material_marca_extension_cd, fecha_factura_dt",
    "oficina_marca_tamanio_envase_extension_mes": "oficina_de_ventas_id, material_marca_cd, material_tamanio_cd, material_envase_cd, material_marca_extension_cd, periodo_mes_dt"
}

# COMMAND ----------

# Se genera un precio para poder valorizar las cajas dadas como regalia, se parte de buscar un valor de precio para el SKU en diferentes niveles.
# Se tienen ocho niveles: cliente-material-dia, cliente-material-mes, ruta-material-dia, ruta-material-mes, oficina-material-dia, oficina-material-mes,
# oficina-marca-tamanio-envase-extension-dia, oficina-marca-tamanio-envase-extension-mes. Estos ultimos dos niveles muy similares al a agregacion que usa cbc Regional
# NOTA: La seccion de identificar el primer valor no nulo solo se deja comentada y se elimina la unica columna de precio generada usada en ese coalesce ya que no
# representa informacion adicional

# Ya que para sacar el precio se evalua sobre una agregacion correspondiente a los niveles mencionados anteriormente por temas de notas de credito/debito puede ser
# negativo, en estos casos se hace la misma evaluacion pero sin tomar en cuenta estos documentos, este valor obtenido es el precio de la caja que se asignara a la regalia.
# En el mismo orden en el que se colocaron anteriormente los niveles se busca el primer campo de precio que se encuentre no nulo y se multiplica por cajas de regalias.

trade_spend_df = (
    # se genera columna de periodo mes a usar en particiones
    facturacion_regalias_unificado_df.join(materiales_df, on="material_id", how="left")
    .withColumn("periodo_mes_dt", F.date_trunc("MONTH", F.col("fecha_factura_dt")))
    # se genera columna de cajas facturadas que se usa luego para evaluar los precios
    .withColumn(
        "cajas_fisicas_facturadas_val",
        F.when(F.col("transaccion_cd") == "regalias", 0).otherwise(
            F.col("cajas_fisicas_val")
        ),
    )
    .selectExpr(
        "*",
        # se genera el descuento
        # la comparacion de ingresos se hace sobre valores absolutos para los casos de lineas negativas
        (
            """
            CASE WHEN ABS(ingreso_referencia_pais_sin_impuesto_val) < ABS(ingreso_oficina_sin_impuesto_val) 
            THEN ingreso_oficina_sin_impuesto_val - facturacion_neta_sin_impuesto_val 
            ELSE ingreso_referencia_pais_sin_impuesto_val - facturacion_neta_sin_impuesto_val END AS monto_descuento_val
            """
        ),
        # se generan los precios para los diferentes niveles de particiones creados anterioremente
        *(
            f"""
            (CASE WHEN (SUM(facturacion_neta_sin_impuesto_val) OVER(PARTITION BY {particion_col})) < 0 
            THEN ROUND((SUM(ingreso_real_facturado_sin_impuesto_val) OVER(PARTITION BY {particion_col})),6) 
            ELSE ROUND((SUM(facturacion_neta_sin_impuesto_val) OVER(PARTITION BY {particion_col})),6) END) / 
            ROUND((SUM(cajas_fisicas_facturadas_val) OVER(PARTITION BY {particion_col})),6) AS precio_{particion_nombre}_val
            """
            for particion_nombre, particion_col in LISTA_PARTICIONES_PRECIOS.items()
        ),
        # se selecciona el primer valor no NULL de precio de regalias
        (
            """
            COALESCE(
                --precio_cliente_material_dia_val,
                --precio_cliente_material_mes_val,
                --precio_ruta_material_dia_val,
                --precio_ruta_material_mes_val,
                --precio_oficina_material_dia_val,
                --precio_oficina_material_mes_val,
                --precio_oficina_marca_tamanio_envase_extension_dia_val,
                precio_oficina_marca_tamanio_envase_extension_mes_val) AS precio_regalia_val
            """
        ),
        # se utiliza el valor para multiplicar por las cajas de regalias
        (
            "CASE WHEN transaccion_cd = 'facturacion' THEN 0 ELSE cajas_fisicas_val * precio_regalia_val END AS monto_regalia_val"
        ),
        # se quitan columnas que ya no son necesarias, permanecen las de precios para revisiones del equipo de RGM del precio que
        # se esta utilizando para calcular el monto de regalias
    )
    .drop(
        "periodo_mes_dt",
        "cajas_fisicas_facturadas_val",
        "material_marca_cd",
        "material_tamanio_cd",
        "material_envase_cd",
        "material_marca_extension_cd",
        "precio_oficina_marca_tamanio_envase_extension_mes_val",
    )
)

# COMMAND ----------

# Guardar tabla

catalog = f"commercial_{conf.env}"
schema = "facturacion_public"
table_name = "trade_spend"
table_full_name = f"{catalog}.{schema}.{table_name}"

path_active_routes = resolve_full_table_path(table_full_name)
print(f"Persisting {table_full_name} on {path_active_routes}")

write_to_datalake(
    trade_spend_df,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option(
            "replaceWhere",
            f"fecha_factura_dt BETWEEN '{min_date_str}' AND '{max_date_str}'",
        )
    ),
    full_table_name=table_full_name,
    full_table_path=path_active_routes,
    retention_days=7,
)
# COMMAND ----------
# Agregar los pasos para creacion de vista RLS

CLIENTE_UNIFICADO_RLS_VIEW_NAME = (
    f"silver_{conf.env}.cbc_master_rls.maestro_clientes_unicos_rls"
)

MATERIAL_RLS_VIEW_NAME = f"silver_{conf.env}.cbc_master_rls.maestro_material_rls"

TRADE_SPEND_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.facturacion_public_rls.trade_spend_rls"
)

view_ddl = f"""
    CREATE OR REPLACE VIEW {TRADE_SPEND_RLS_VIEW_NAME} AS (
    SELECT fact.* FROM commercial_{conf.env}.facturacion_public.trade_spend fact
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    INNER JOIN {MATERIAL_RLS_VIEW_NAME} mat
    USING (material_id)
    )
"""

spark.sql(view_ddl)
