# Databricks notebook source

from datetime import datetime, timedelta

import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pycoritas.utils.tz import days_to_subtract, get_current_date_str
from pyspark.sql.window import Window

from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()

# COMMAND ----------
# Seteamos toda la config de parámetros y tablas a utilizar
country_cd = conf.country_cd
days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"
fecha_legacy = "2025-03-15"

if conf.facturacion_min_date_str:
    min_date_str = conf.facturacion_min_date_str  # fecha enviada en el parametro
elif days_range:
    min_date_str = days_to_subtract(days_range).strftime(date_format)  # ayer
else:
    min_date_str = get_current_date_str()  # hoy, si no hay parametro de days_range

if conf.facturacion_full_run:
    full_run = True
    min_date_str = "2000-01-01"
else:
    full_run = False

# Inputs
maestro_facturacion_table = (
    conf.silver.tables.maestro_facturacion_enriched
)  # ya tiene país en el conf, paso previo
composicion_combos_table = (
    conf.silver.tables.composicion_combos
)  # ya tiene país en el conf
maestro_materiales_table = conf.silver.tables.maestro_materiales  # no tiene país
historico_precios_agrupados_table = conf.silver.tables.historico_precios_agrupados
tasa_cambio_table = conf.commercial.tables.tasa_cambio

# Outputs
maestro_facturacion_explosionado_table = (
    conf.silver.tables.maestro_facturacion_explosionado
)  # tiene país en el conf

# COMMAND ----------
# Ahora comenzamos a explosionar los combos
df_facturacion = latest_by_str(
    spark.table(maestro_facturacion_table).distinct(),
    col="fecha_ejecucion_dt",
    drop_col=False,
)
df_combos = spark.read.table(composicion_combos_table)
df_materiales = spark.read.table(maestro_materiales_table)
# elimino las regalías del combo, ya que esas no se facturan
df_combos = df_combos.where(F.col("regalia_flag") == 0).select(
    F.col("organizacion_de_ventas_id"),
    F.col("material_principal_id"),
    F.col("material_explosionado_id").alias("material_id"),
    F.col("unidades_por_combo_val"),
)
df_precios_final = spark.read.table(historico_precios_agrupados_table)

# COMMAND ----------
# Expando el DF de facturas con la explosión de combos
df_facturacion_explosionado = df_facturacion.join(
    df_combos, on=["organizacion_de_ventas_id", "material_principal_id"], how="left"
)
# añado un flag para saber si el material es un combo (el maestro fact original no tiene este flag)
df_facturacion_explosionado = df_facturacion_explosionado.withColumn(
    "material_principal_combo_flag",
    F.when(F.col("material_id").isNull(), F.lit(0)).otherwise(F.lit(1)),
)

# ahora termino de llenar la columna material_id para los que no eran combo
df_facturacion_explosionado = df_facturacion_explosionado.withColumn(
    "material_id",
    F.when(F.col("material_id").isNull(), F.col("material_principal_id")).otherwise(
        F.col("material_id")
    ),
)

# ahora complementamos los datos de cajas y unidades con el maestro de materiales

df_materiales = df_materiales.select(
    "material_id",
    "material_txt",
    "material_tipo_txt",
    "material_consolidado_val",
    "material_caja_fisica_val",
    "material_caja_8oz_val",
    "cajas_12onz_factor_val",
    "cajas_caribbean_factor_val",
)

# No sabemos si deberíamos quitar los materiales no terminados. Esto afectaría la explosión de combos.
# Si fuera así, todo este bloque de código tendría que moverse a antes de la explosión de combos, para que no
#   se recalculen los KWZI con un material que luego se elimina
# Vamos a deshabilitar este filtro por ahora

# df_materiales = df_materiales.where(F.col("material_tipo_txt") == "Producto Terminado")

df_facturacion_explosionado = df_facturacion_explosionado.join(
    df_materiales, on="material_id", how="inner"
)  # este inner join va a eliminar los materiales "no terminados" en un combo

# COMMAND ----------
# Ahora separo el dataframe en 2 para no procesar en vano, luego los volvemos a unir
df_facturacion_combos = df_facturacion_explosionado.where(
    F.col("material_principal_combo_flag") == 1
)
df_facturacion_singles = df_facturacion_explosionado.where(
    F.col("material_principal_combo_flag") == 0
)


# COMMAND ----------
# Ahora quiero recalcular unidades_qty en base a la composición del combo
df_combos_unidades = df_facturacion_combos.groupBy(
    "organizacion_de_ventas_id",
    "factura_id",
    "posicion_sap_val",
    "material_principal_id",
).agg(F.sum("unidades_por_combo_val").alias("total_unidades_por_combo"))

df_facturacion_combos = df_facturacion_combos.join(
    df_combos_unidades,
    on=[
        "organizacion_de_ventas_id",
        "factura_id",
        "posicion_sap_val",
        "material_principal_id",
    ],
    how="left",
)

# Con esto ya tengo cuántas unidades del material_id me quedan
df_facturacion_combos = df_facturacion_combos.withColumn(
    "unidades_qty",
    F.round(
        (
            (
                F.when(F.col("unidades_qty") == 0, F.lit(1)).otherwise(
                    F.col("unidades_qty")
                )
                / F.col("total_unidades_por_combo")
            )
            * F.col("unidades_por_combo_val")
        ),
        2,
    ),
)

# COMMAND ----------
# Ahora necesito traer los históricos de precios para recalcular todas las demás columnas de ingresos
# Esto va a hacer que se multipliquen las filas, porque hay muchos precios para cada SKU según fecha, tenemos que buscar la más cercana
df_facturacion_combos = df_facturacion_combos.join(
    df_precios_final,
    on=["organizacion_de_ventas_id", "oficina_de_ventas_id", "material_id"],
    how="left",
)

# Hay escenarios en que no existe la combinación de oficina_de_ventas_id y material_id, por lo que hacemos otra iteración para llenar los nulos
df_facturacion_combos_nulos = df_facturacion_combos.where(
    (F.col("anio_precio_cd").isNull()) | (F.col("mes_precio_cd").isNull())
)

# Chequeamos si se debe realizar el cálculo adicional
if not df_facturacion_combos_nulos.isEmpty():
    df_facturacion_combos = df_facturacion_combos.where(
        (F.col("anio_precio_cd").isNotNull()) & (F.col("mes_precio_cd").isNotNull())
    )
    # Remuevo las columnas del DF de precios antes de volver a unirlo.
    df_facturacion_combos_nulos = df_facturacion_combos_nulos.drop(
        "anio_precio_cd", "mes_precio_cd", "precio_promedio_val"
    )

    # Dropeo oficina de ventas para que pueda hacer join sin esa columna
    df_precios_final = df_precios_final.drop("oficina_de_ventas_id")

    # Vuelvo a hacer el join, pero esta vez solo por organizacion de ventas
    df_facturacion_combos_nulos = df_facturacion_combos_nulos.join(
        df_precios_final,
        on=["organizacion_de_ventas_id", "material_id"],
        how="left",
    )
    # Finalmente, unifico los dataframes, con esto ya no me deberían quedar precios nulos.
    df_facturacion_combos = df_facturacion_combos.unionByName(
        df_facturacion_combos_nulos, allowMissingColumns=False
    )

# Ahora necesitamos establecer cuál es el precio más cercano a la fecha de la factura
# Asigno una variable de fecha para poder hacer la resta.

df_facturacion_combos = df_facturacion_combos.withColumn(
    "fecha_precio_dt",
    F.concat(
        F.col("anio_precio_cd"),
        F.lit("-"),
        F.lpad(F.col("mes_precio_cd"), 2, "0"),
        F.lit("-01"),
    ).cast("date"),
)

# Ahora buscamos la fecha más cercana de precio a la fecha de la factura, este cálculo es pesado
df_facturacion_combos = df_facturacion_combos.withColumn(
    "diferencia_dias_precio_val",
    F.abs(F.datediff(F.col("fecha_precio_dt"), F.col("fecha_factura_dt"))),
)

df_facturacion_combos = df_facturacion_combos.withColumn(
    "diferencia_dias_precio_mas_cercano_val",
    F.row_number().over(
        Window.partitionBy(
            "organizacion_de_ventas_id",
            "oficina_de_ventas_id",
            "factura_id",
            "posicion_sap_val",
            "material_principal_id",
            "material_id",
        ).orderBy(
            "diferencia_dias_precio_val"
        )  # por default, ascending = true
    ),
).where(F.col("diferencia_dias_precio_mas_cercano_val") == 1)

# COMMAND ----------
# En teoría, aquí ya nos deberíamos haber quedado con una sola fila por material explosionado de la factura
# Esta fila tiene el precio registrado más cercano a la fecha del pedido
# Ahora necesitamos establecer una proporción % de cuánto pesa cada material_id en el material_principal_id según su precio
# Esta proporción la usaremos para recalcular los KWZI más adelante

df_facturacion_combos = df_facturacion_combos.withColumn(
    "precio_promedio_val",
    F.when(F.col("precio_promedio_val").isNull(), F.lit(0)).otherwise(
        F.col("precio_promedio_val")
    ),
)  # En caso de que el material no tenga precio

df_facturacion_combos = df_facturacion_combos.withColumn(
    "precio_total_val", (F.col("precio_promedio_val") * F.col("unidades_qty"))
)  # Esto nos da el valor total del material en ese combo

# Ahora sumamos todos y sacamos la proporción
# Nota: En el historico_precios_legacy no hay precios del material_principal_id, así que lo calculamos sumando los hijos
# Esto no tiene que ser exacto, es solo para establecer una proporción
df_precio_mat_principal = df_facturacion_combos.groupBy(
    "organizacion_de_ventas_id",
    "factura_id",
    "posicion_sap_val",
    "material_principal_id",
).agg(F.sum(F.col("precio_total_val")).alias("precio_material_principal_val"))

# Ahora inserto esta columna nueva al dataframe anterior
df_facturacion_combos = df_facturacion_combos.join(
    df_precio_mat_principal,
    on=[
        "organizacion_de_ventas_id",
        "factura_id",
        "posicion_sap_val",
        "material_principal_id",
    ],
    how="left",
)

# Ahora distribuimos el valor del combo entre los skus que la componen, estableciendo una proporción
df_facturacion_combos = df_facturacion_combos.withColumn(
    "proporcion_para_recalculo_val",
    F.lit(1) / ((F.col("precio_material_principal_val") / F.col("precio_total_val"))),
)

# COMMAND ----------
# Ahora necesitamos recalcular los KWZIs en base a 'proporcion_para_recalculo_val', es decir, multiplicarlos por este valor.
# Los KWZI que necesitamos para poder recrear todas las columnas del maestro de facturación son:
# - KZWI1 - ingreso_cliente_sin_impuesto_val
# - KZWI3 - ingreso_real_facturado_sin_impuesto_val
# - KZWI4 - ingreso_oficina_sin_impuesto_val
# - KZWI6 - ingreso_cliente_con_impuesto_val
# - YYKZWI7 - ingreso_oficina_con_impuesto_val
# - YYKZWI12 - impuesto_selectivo_consumo_val
# - YYKZWI13 - impuesto_municipal_val
# - YYKZWI16 - notas_credito_debito_val
# - YYKZWI19 - ingreso_real_facturado_con_impuesto_val
# - YYKZWI23 - ingreso_referencia_pais_sin_impuesto_val
# - YYKZWI24 - ingreso_referencia_pais_con_impuesto_val

# - Los demás campos son sumas o restas entre estas columnas, así que se calculan después:
# - descuento_canal_sin_impuesto_val: YYKZWI23 - KZWI4
# - descuento_canal_con_impuesto_val: YYKZWI24 - YYKZWI7
# - descuento_grupo_precios_sin_impuesto_val: KZWI4 - KZWI1
# - descuento_grupo_precios_con_impuesto_val: YYKZWI7 - KZWI6
# - descuento_factura_sin_impuesto_val: KZWI1 - KZWI3
# - descuento_factura_con_impuesto_val: KZWI6 - YYKZWI19
# - facturacion_neta_sin_impuesto_val: KZWI3 + YYKZWI16
# - facturacion_neta_con_impuesto_val: YYKZWI19 + YYKZWI16

# Dudas o consultas de esta definición, con Edgar Similox
# Solo vamos a seleccionar y recalcular estos en base al valor del SKU en el combo

# El renamer ya les había cambiado de nombre, así que tocará crear un array y hacer un for
cols_to_recalculate = [
    "condicion_precios_kwzi_1_val",
    "condicion_precios_kwzi_3_val",
    "condicion_precios_kwzi_4_val",
    "condicion_precios_kwzi_6_val",
    "condicion_precios_yykwzi_7_val",
    "condicion_precios_yykwzi_12_val",
    "condicion_precios_yykwzi_13_val",
    "condicion_precios_yykwzi_16_val",
    "condicion_precios_yykwzi_19_val",
    "condicion_precios_yykwzi_23_val",
    "condicion_precios_yykwzi_24_val",
]

# en realidad no se llaman kawazakis, pero suena gracioso
for col in cols_to_recalculate:
    df_facturacion_combos = df_facturacion_combos.withColumn(
        col,
        (F.col(col) * F.col("proporcion_para_recalculo_val")),
    )

# Listo, terminó la tortura de explosión de combos.

# COMMAND ----------
# Dropeo todas las columnas temporales que usé para calcular proporciones.
# Tal vez deberíamos conservarlos para auditar la explosión de combos?
# Con el unionByName quedarían nulos los del DataFrame 'df_facturacion_singles'

# df_facturacion_combos = df_facturacion_combos.drop(
#     "total_unidades_por_combo",
#     "fecha_precio_dt",
#     "diferencia_dias_precio_val",
#     "diferencia_dias_precio_mas_cercano_val",
#     "precio_promedio_val",
#     "precio_total_val",
#     "precio_material_principal_val",
#     "proporcion_para_recalculo_val"
# )

# COMMAND ----------

# Unimos los dataframes, con fe
df_facturacion_singles = df_facturacion_singles.unionByName(
    df_facturacion_combos, allowMissingColumns=True
)

# COMMAND ----------

# Ahora que ya tenemos el DF unificado, regresamos a los KAGAZAWAS para calcular las columnas que nos faltan:
# - descuento_canal_sin_impuesto_val: YYKZWI23 - KZWI4
# - descuento_canal_con_impuesto_val: YYKZWI24 - YYKZWI17
# - descuento_grupo_precios_sin_impuesto_val: KZWI4 - KZWI1
# - descuento_grupo_precios_con_impuesto_val: YYKZWI17 - KZWI6
# - descuento_factura_sin_impuesto_val: KZWI1 - KZWI3
# - descuento_factura_con_impuesto_val: KZWI6 - YYKZWI19
# - facturacion_neta_sin_impuesto_val: KZWI3 + YYKZWI16
# - facturacion_neta_con_impuesto_val: YYKZWI19 + YYKZWI16

# En qué mal momento los renombré, dios. Y al final del flujo los voy a tener que renombrar de nuevo xD

df_facturacion_explosionado = (
    df_facturacion_singles.withColumn(
        "descuento_canal_sin_impuesto_val",
        (
            F.col("condicion_precios_yykwzi_23_val")
            - F.col("condicion_precios_kwzi_4_val")
        ),
    )
    .withColumn(
        "descuento_canal_con_impuesto_val",
        (
            F.col("condicion_precios_yykwzi_24_val")
            - F.col("condicion_precios_yykwzi_17_val")
        ),
    )
    .withColumn(
        "descuento_grupo_precios_sin_impuesto_val",
        (F.col("condicion_precios_kwzi_4_val") - F.col("condicion_precios_kwzi_1_val")),
    )
    .withColumn(
        "descuento_grupo_precios_con_impuesto_val",
        (
            F.col("condicion_precios_yykwzi_17_val")
            - F.col("condicion_precios_kwzi_6_val")
        ),
    )
    .withColumn(
        "descuento_factura_sin_impuesto_val",
        (F.col("condicion_precios_kwzi_1_val") - F.col("condicion_precios_kwzi_3_val")),
    )
    .withColumn(
        "descuento_factura_con_impuesto_val",
        (
            F.col("condicion_precios_kwzi_6_val")
            - F.col("condicion_precios_yykwzi_19_val")
        ),
    )
    .withColumn(
        "facturacion_neta_sin_impuesto_val",
        (
            F.col("condicion_precios_kwzi_3_val")
            + F.col("condicion_precios_yykwzi_16_val")
        ),
    )
    .withColumn(
        "facturacion_neta_con_impuesto_val",
        (
            F.col("condicion_precios_yykwzi_19_val")
            + F.col("condicion_precios_yykwzi_16_val")
        ),
    )
)

# COMMAND ----------
rename_dict = {
    "condicion_precios_kwzi_1_val": "ingreso_cliente_sin_impuesto_val",
    "condicion_precios_kwzi_3_val": "ingreso_real_facturado_sin_impuesto_val",
    "condicion_precios_kwzi_4_val": "ingreso_oficina_sin_impuesto_val",
    "condicion_precios_kwzi_6_val": "ingreso_cliente_con_impuesto_val",
    "condicion_precios_yykwzi_12_val": "impuesto_selectivo_consumo_val",
    "condicion_precios_yykwzi_13_val": "impuesto_municipal_val",
    "condicion_precios_yykwzi_16_val": "notas_credito_debito_val",
    "condicion_precios_yykwzi_17_val": "ingreso_oficina_con_impuesto_val",
    "condicion_precios_yykwzi_19_val": "ingreso_real_facturado_con_impuesto_val",
    "condicion_precios_yykwzi_23_val": "ingreso_referencia_pais_sin_impuesto_val",
    "condicion_precios_yykwzi_24_val": "ingreso_referencia_pais_con_impuesto_val",
}

for k, v in rename_dict.items():
    df_facturacion_explosionado = df_facturacion_explosionado.withColumnRenamed(
        k, v
    )  # esto hace el rename de los kawazakis que queremos dejar en la tabla

# COMMAND ----------

# Añadir el tipo de cambio y la facturación en USD

df_divisas = spark.read.table(tasa_cambio_table)

# Intentamos encontrar el tipo de cambio a fecha_factura_dt (FKDAT)
# Pero si no lo encontramos intentamos usar el tipo de cambio a fecha_creacion_factura_dt (ERDAT)
# Esto puede ser por ejemplo si se crea una factura con fecha a futuro
df_facturacion_explosionado = df_facturacion_explosionado.join(
    df_divisas.where("divisa_fuente_cd = 'USD'").select(
        F.col("divisa_destino_cd").alias("divisa_comercial_cd"),
        F.col("fecha_dt").alias("fecha_factura_dt"),
        F.col("tasa_cambio_divisa_val").alias("tasa_cambio_usd_fecha_factura_val"),
    ),
    on=["divisa_comercial_cd", "fecha_factura_dt"],
    how="left",
)

# Ahora hago join por fecha_creacion_factura_dt
df_facturacion_explosionado = df_facturacion_explosionado.join(
    df_divisas.where("divisa_fuente_cd = 'USD'").select(
        F.col("divisa_destino_cd").alias("divisa_comercial_cd"),
        F.col("fecha_dt").alias("fecha_creacion_factura_dt"),
        F.col("tasa_cambio_divisa_val").alias("tasa_cambio_usd_fecha_creacion_val"),
    ),
    on=["divisa_comercial_cd", "fecha_creacion_factura_dt"],
    how="left",
)

df_facturacion_explosionado = df_facturacion_explosionado.withColumn(
    "tasa_cambio_usd_val",
    F.when(F.col("divisa_comercial_cd") == "USD", F.lit(1.0))
    .when(
        F.col("tasa_cambio_usd_fecha_factura_val").isNotNull(),
        F.col("tasa_cambio_usd_fecha_factura_val"),
    )
    .otherwise(F.col("tasa_cambio_usd_fecha_creacion_val")),
).drop("tasa_cambio_usd_fecha_factura_val", "tasa_cambio_usd_fecha_creacion_val")

# Finalmente, calculo el campo de facturacion en USD
df_facturacion_explosionado = df_facturacion_explosionado.withColumn(
    "facturacion_neta_sin_impuesto_usd_val",
    F.col("facturacion_neta_sin_impuesto_val") / F.col("tasa_cambio_usd_val"),
)

# COMMAND ----------
# Ahora recalculamos las cajas vendidas

df_facturacion_explosionado = (
    df_facturacion_explosionado.withColumn(
        "cajas_fisicas_val",
        F.round((F.col("material_consolidado_val") * F.col("unidades_qty")), 2),
    )
    .withColumn(
        "cajas_facturadas_val",
        F.round((F.col("material_caja_fisica_val") * F.col("unidades_qty")), 2),
    )
    .withColumn(
        "cajas_8oz_val", (F.col("material_caja_8oz_val") * F.col("unidades_qty"))
    )
    .withColumn(
        "cajas_12oz_val", (F.col("cajas_12onz_factor_val") * F.col("unidades_qty"))
    )
    .withColumn(
        "cajas_caribe_val",
        (F.col("cajas_caribbean_factor_val") * F.col("unidades_qty")),
    )
)

# Colorín colorado, este Task se ha acabado.
# Mentira, falta guardar la tabla


# COMMAND ----------
# Guardamos la tabla con fecha de ejecución

df_facturacion_explosionado = df_facturacion_explosionado.withColumn(
    "fecha_ejecucion_dt", F.lit(get_current_date_str())
)

path_core_facturas = resolve_full_table_path(maestro_facturacion_explosionado_table)
print(f"Writing {maestro_facturacion_explosionado_table} in {path_core_facturas}")

write_to_datalake(
    df_facturacion_explosionado,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")
        # .option("mergeSchema", "true")
        # .option("replaceWhere", f"fecha_ejecucion_dt == '{get_current_date_str()}'")
        # .partitionBy("fecha_ejecucion_dt")
    ),
    full_table_name=maestro_facturacion_explosionado_table,
    full_table_path=path_core_facturas,
    retention_days=7,
)
