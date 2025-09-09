# Databricks notebook source

from datetime import datetime, timedelta
from functools import reduce
import pyspark.sql.types as T
import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.pyspark import latest_by_str
from pycoritas.utils.tz import days_to_subtract, get_current_date_str
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()

# COMMAND ----------

# Seteamos toda la config de tablas a utilizar
country_cd = conf.country_cd
maestro_pedidos = conf.silver.tables.maestro_pedidos  # input
facturacion_integrado = f"{conf.silver.tables.facturas_integrado}_{country_cd}"  # input
paises_sin_maestro_cliente = conf.params.facturacion.paises_sin_maestro_cliente

# Tablas que no están divididas por país, estas se usan mayormente para el cálculo de pedidos asistidos
# o pedidos villanos
pedidos_transaccional_header = (
    conf.commercial.tables.pedidos_transaccional_header
)  # input
lista_visitas = conf.commercial.tables.lista_visitas  # input
maestro_visitas = conf.commercial.tables.maestro_visitas  # input
facturacion_b2b = conf.commercial.tables.facturacion_b2b  # input
efectividad_visitas = (
    "reports_prd.cbc_regional.rtm_rep_efectividad_con_pedidos"  # input
)
maestro_clientes = (
    conf.silver.tables.maestro_clientes
)  # input, ya tiene pais en el conf

# Outputs
maestro_facturacion = (
    conf.silver.tables.maestro_facturacion_enriched
)  # output, ya tiene país en el conf

# COMMAND ----------

# Seteamos parametros

days_range = conf.facturacion_days_range
date_format = "%Y-%m-%d"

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

# Seteamos utilitarios


def null_safe_join(
    left_df: DataFrame, right_df: DataFrame, join_cols: list, how: str
) -> DataFrame:
    right_df = right_df.withColumnsRenamed({i: f"drop_{i}" for i in join_cols})
    join_condition = [F.col(i).eqNullSafe(F.col(f"drop_{i}")) for i in join_cols]
    joined_df = left_df.join(right_df, join_condition, how).drop(
        *[f"drop_{i}" for i in join_cols]
    )
    return joined_df


def get_geo_distance(
    df: DataFrame,
    lat1_col: str,
    long1_col: str,
    lat2_col: str,
    long2_col: str,
):
    # Ref - https://en.wikipedia.org/wiki/Great-circle_distance#Formulae
    # We are using haversine formaula to derive this Distance between two Co-ordinates

    output_df = df.withColumn(
        "distancia_visita_mas_reciente_metros_val",
        F.round(
            (
                F.acos(
                    (
                        F.sin(F.radians(F.col(lat1_col)))
                        * F.sin(F.radians(F.col(lat2_col)))
                    )
                    + (
                        (
                            F.cos(F.radians(F.col(lat1_col)))
                            * F.cos(F.radians(F.col(lat2_col)))
                        )
                        * (F.cos(F.radians(long1_col) - F.radians(long2_col)))
                    )
                )
                * F.lit(6371.0)
            ),
            4,
        )
        * 1000,  # convertir a metros
    )
    return output_df


# Esta fecha se utiliza para buscar 2 semanas hacia atrás por default, así no tenemos que leer todo el dataframe.
# Se usan 2 semanas porque es un tiempo razonable en que se puede modificar una orden/factura.
lookup_date = (
    datetime.strptime(min_date_str, date_format) - timedelta(days=60)
).strftime(date_format)

# Eliminar
print(min_date_str)
print(lookup_date)


# COMMAND ----------

# Leemos las tablas que vamos a procesar y filtramos, según si es un run incremental o full_run
# Las que no están dentro del if, no se pueden filtrar por fecha

# Tablas que ya están separadas por país
if country_cd.upper() in paises_sin_maestro_cliente:
    schema = T.StructType(
        [
            T.StructField("cliente_id", T.StringType(), True),
            T.StructField("latitud_val", T.DoubleType(), True),
            T.StructField("longitud_val", T.DoubleType(), True),
        ]
    )
    df_maestro_clientes = spark.createDataFrame([], schema)
else:
    df_maestro_clientes = spark.table(
        maestro_clientes
    )  # esta no tiene para filtrar por fecha

df_facturacion = latest_by_str(
    spark.table(facturacion_integrado).distinct(),
    col="fecha_ejecucion_dt",
    drop_col=False,
).where(
    (F.col("fecha_modificacion_dt") >= min_date_str)
    | (F.col("fecha_creacion_factura_dt") >= min_date_str)
)

df_pedidos = spark.read.table(
    maestro_pedidos
)  # esta tabla tiene todo el histórico de pedidos con su último update
# Tablas que se pueden filtrar por país
df_pedidos_transaccional_header = spark.read.table(pedidos_transaccional_header).where(
    F.col("pais_cd") == country_cd.upper()
)
df_facturacion_b2b = spark.read.table(facturacion_b2b).where(
    F.col("pais_cd") == country_cd.upper()
)

# Tablas que no tienen cómo filtrarse por país (F)
df_efectividad_visitas = spark.read.table(efectividad_visitas)
df_lista_visitas = spark.read.table(lista_visitas)
df_maestro_visitas = spark.read.table(maestro_visitas)

# Optimizamos el procesamiento, tomando únicamente los datos que vamos a necesitar para el run incremental
if not full_run:
    df_pedidos = df_pedidos.filter(
        (F.col("fecha_creacion_dt") >= lookup_date)
        | (F.col("fecha_modificacion_dt") >= lookup_date)
    )  # aquí traemos más antiguas para hacer joins,  tiene particion (clusterBy)
    df_pedidos_transaccional_header = df_pedidos_transaccional_header.filter(
        F.col("fecha_pedido_dt") >= lookup_date
    )  # tiene particion
    df_lista_visitas = df_lista_visitas.filter(
        F.col("fecha_ejecucion_dt") >= lookup_date
    )  # tiene particion
    df_maestro_visitas = df_maestro_visitas.filter(
        F.col("fecha_visita_dt") >= lookup_date
    )  # no tiene particion
    df_facturacion_b2b = df_facturacion_b2b.filter(
        F.col("fecha_pedido_dt") >= lookup_date
    )  # no tiene particion
    df_efectividad_visitas = df_efectividad_visitas.filter(
        F.col("fecha_visita_dt") >= lookup_date
    )  # tiene particion


# COMMAND ----------

# Empieza el procesamiento
# Primero nos quedamos solo con la última factura válida del lote de facturas que estamos procesando
df_facturacion_ultima = df_facturacion.withColumn(
    "fecha_evaluacion_dt",
    F.when(
        F.col("fecha_modificacion_dt").isNull(), F.col("fecha_creacion_factura_dt")
    ).otherwise(F.col("fecha_modificacion_dt")),
)  # se toma como ERDAT(creacion) la fecha de modificacion para los registros que no tengan fecha de modificacion (AEDAT)

window_fecha = Window.partitionBy(
    "organizacion_de_ventas_id",
    "oficina_de_ventas_id",
    "factura_id",
    "posicion_sap_val",
    "material_principal_id",
    "factura_cd",
).orderBy(F.col("fecha_evaluacion_dt").desc())

df_facturacion_ultima = df_facturacion_ultima.withColumn(
    "ultimo_registro_flag", F.row_number().over(window_fecha)
)
df_facturacion = df_facturacion_ultima.filter(F.col("ultimo_registro_flag") == 1)
df_facturacion = df_facturacion.drop("fecha_evaluacion_dt", "ultimo_registro_flag")

# Luego hacemos join con pedidos para traer unos campos que vamos a necesitar
df_facturacion = df_facturacion.join(
    df_pedidos.select(
        F.col("pedido_id").alias("documento_ventas_id"),
        F.col("motivo_pedido_cd"),
        F.col("tipo_documento_de_venta_cd"),
        F.col("fecha_pedido_dt"),
        F.col(
            "documento_entrega_original_id"
        ),  # esto se usa para calcular rechazos luego
    ),
    on="documento_ventas_id",
    how="left",
)

# No me juzguen, así estaba el maestro anterior
df_facturacion = df_facturacion.withColumn(
    "motivo_pedido_cd",
    F.when(F.col("motivo_pedido_cd").isNull(), F.lit("")).otherwise(
        F.col("motivo_pedido_cd")
    ),
)

# COMMAND ----------
display(df_facturacion.where(F.col("fecha_pedido_dt").isNull()))

# COMMAND ----------

# Primero calculamos los pedidos asistidos, esta parte es gigante
# Seteamos los parámetros que se usan para el cálculo
historic_start_date = "2023-03-15"  # esta es la fecha más antigua en pedidos_transaccional_header_unfiltered
time_range_minutes_same_client: float = (
    15.0  # Default a 15 minutos antes o después de la visita
)
time_range_minutes_closest_visit: float = 10.0
distance_range_meters_same_client: float = 100.0
distance_range_meters_closest_visit: float = 200.0

# creamos un DF con lo mínimo indispensable para poder procesar lo que sigue
required_cols = [
    "factura_id",
    "cliente_id",
    "ruta_id",
    "fecha_pedido_dt",
    "motivo_pedido_cd",
]

# Guardo el snapshot de facturas en otro dataframe
df_fact_completo = df_facturacion

# Ahora aplico toda la lógica de proceasmiento sobre el df_facturacion, y luego lo volveremos a unir
df_facturacion = df_facturacion.select(required_cols).distinct()

# traemos la hora de creación del pedido
df_pedidos_transaccional_header = df_pedidos_transaccional_header.groupBy(
    "cliente_id", "fecha_pedido_dt", "motivo_pedido_cd"
).agg(F.min("hora_creacion_local_ts").alias("hora_creacion_local_ts"))

df_facturacion = df_facturacion.join(
    df_pedidos_transaccional_header,
    on=["cliente_id", "fecha_pedido_dt", "motivo_pedido_cd"],
    how="left",
)
# Ahora traemos la hora de visita
# En rtm_rep_efectividad_con_pedidos se guarda una sola visita por día (la más cercana)
# La tabla se actualiza cada 30 minutos, así que debería ser medianamente 'real-time'
# En ese entendido, el groupby en realidad es un poco innecesario, pero
# igual lo incluyo para evitar duplicados si algo falla en esa tabla.
# A veces hay clientes que tienen 2, 3 o 4 visitas en el mismo día, y en ese caso no hay
# una forma muy exacta de determinar en qué visita sucedió la compra.
# Esto va a generar un pequeño % de error que hay que tener en cuenta.

df_efectividad_visitas = (
    df_efectividad_visitas.where(F.col("distancia_val") >= 0)
    .withColumn(
        "visita_presencial_flag",
        F.when(
            F.col("distancia_val") < distance_range_meters_same_client, F.lit(1)
        ).otherwise(F.lit(0)),
    )
    .withColumnRenamed("fecha_visita_dt", "fecha_pedido_dt")
)

df_efectividad_visitas = df_efectividad_visitas.groupBy(
    "cliente_id", "fecha_pedido_dt"
).agg(
    F.min("distancia_val").alias("distancia_val"),
    F.max("visita_presencial_flag").alias("visita_presencial_flag"),
    F.min("hora_inicio_visita_ts").alias("hora_inicio_visita_ts"),
    F.min("hora_fin_visita_ts").alias("hora_fin_visita_ts"),
)

df_facturacion = df_facturacion.join(
    df_efectividad_visitas,
    on=["cliente_id", "fecha_pedido_dt"],
    how="left",
)

# Ahora traemos la planificación de visitas
# Adds planned visits data to an orders table that will be used to determine if the order
# was made off-frequency, or if it was made during a 'mirror' frequency.

df_lista_visitas = (
    df_lista_visitas.select("cliente_id", "ruta_id", "fecha_ejecucion_dt")
    .withColumnRenamed("fecha_ejecucion_dt", "fecha_visita_programada_dt")
    .dropDuplicates()
)

# Join with lista visitas, now we will have multiple rows for each order
df_facturacion = df_facturacion.join(
    df_lista_visitas, ["cliente_id", "ruta_id"], "left"
)

# Calculate date difference between order date and planned visit date
df_facturacion_window = df_facturacion.withColumn(
    "diferencia_dias_pedido_visita_val",
    F.abs(F.datediff(F.col("fecha_pedido_dt"), F.col("fecha_visita_programada_dt"))),
)
# Now we apply a window function to get the closest planned visit to the order date
pedidosWindow = Window.partitionBy(
    "factura_id",
    "fecha_pedido_dt",
    "cliente_id",
    "motivo_pedido_cd",
    "hora_creacion_local_ts",
).orderBy(F.asc("diferencia_dias_pedido_visita_val"))
df_facturacion_window = df_facturacion_window.withColumn(
    "row_num", F.row_number().over(pedidosWindow)
)
# We keep the lowest match, if it's 0 it means it happened on the same day of the planned visit
df_facturacion = df_facturacion_window.where(F.col("row_num") == 1).drop("row_num")

# COMMAND ----------

# Now we have to calculate the 'mirror' frequencies:
# Lunes - Jueves
# Martes - Viernes
# Miércoles - Sábado
# dayofweek: 1 = domingo, 7 = sabado
df_facturacion = df_facturacion.withColumn(
    "dia_de_semana_pedido_val", F.dayofweek(F.col("fecha_pedido_dt"))
)
df_facturacion = df_facturacion.withColumn(
    "dia_de_semana_visita_planeada_val",
    F.dayofweek(F.col("fecha_visita_programada_dt")),
)
# Creamos un DataFrame de días para mergear
days_df = spark.createDataFrame(
    [
        (1, "Domingo", None, None),
        (2, "Lunes", 5, "Jueves"),
        (3, "Martes", 6, "Viernes"),
        (4, "Miércoles", 7, "Sábado"),
        (5, "Jueves", 2, "Lunes"),
        (6, "Viernes", 3, "Martes"),
        (7, "Sábado", 4, "Miércoles"),
    ],
    [
        "dia_de_semana_visita_planeada_val",
        "dia_de_semana_visita_planeada_txt",
        "dia_de_frecuencia_espejo_val",
        "dia_de_frecuencia_espejo_txt",
    ],
)

# COMMAND ----------

# Ahora necesitamos calcular lo siguiente:
#
# - Si el día del pedido es = al día de la frecuencia espejo, entonces se flagea como pedido en ruta espejo
# - Si el día del pedido no es ni el día de la visita planeada, ni el día de la ruta espejo, entonces es un pedido
#   fuera de frecuencia.
# - Si el pedido fue el mismo día de la visita... ambos flags en 0
# Primero le asignamos el día de la frecuencia espejo a la fecha de visita planeada
df_facturacion = df_facturacion.join(
    days_df, "dia_de_semana_visita_planeada_val", "left"
)
# Ahora calculamos las condiciones
# Primero si fue en frecuencia espejo
df_facturacion = df_facturacion.withColumn(
    "pedido_en_frecuencia_espejo_flag",
    F.when(
        (F.col("dia_de_semana_pedido_val") == F.col("dia_de_frecuencia_espejo_val")),
        F.lit(1),
    ).otherwise(F.lit(0)),
)
# Ahora calculamos si fue en frecuencia, o fuera de frecuencia
df_facturacion = df_facturacion.withColumn(
    "pedido_en_frecuencia_regular_flag",
    F.when(
        (F.col("fecha_visita_programada_dt") == F.col("fecha_pedido_dt")),
        F.lit(1),
    ).otherwise(F.lit(0)),
)


# COMMAND ----------
# Ahora calculamos la visita más cercana
# Gets the closest visit (temporarily to another one)
# WARNING: This function takes a long time because it will join an order with multiple visits

# Nota: No se si usar el maestro cliente sea la mejor opción aquí, sería ideal
#   una tabla que tenga el snapshot del cliente de manera mensual

df_maestro_clientes = df_maestro_clientes.select(
    "cliente_id", "latitud_val", "longitud_val"
)

# Performance Improvement:
# Filtramos el DF de pedidos para quedarnos solo con aquellos que tienen hora de pedido y así
#   evitamos joinear filas que al final no van a poder calcularse
pedidos_plus_df = df_facturacion.where(F.col("hora_creacion_local_ts").isNotNull())

# Performance Improvement:
# Tratamos de quedarnos con una sola fila por pedido
# Nos quedamos solo con las columnas que necesitamos para el DF intermedio
pedidos_plus_df = pedidos_plus_df.select(
    "cliente_id",
    "ruta_id",
    "fecha_pedido_dt",
    "motivo_pedido_cd",
    "hora_creacion_local_ts",
).distinct()

# Agregamos las coordenadas de cada cliente
pedidos_plus_df = pedidos_plus_df.join(df_maestro_clientes, "cliente_id", "left")

# COMMAND ----------

# Ahora tenemos que traer todas las visitas para poder matchear con los pedidos de cada día
# Performance Improvement:
# Usamos visitas a partir de '2023-03-15' porque no hay data de hora de pedido antes de esa fecha
# así que no tendría sentido comparar más atrás

visitas_lookup_date = lookup_date
if visitas_lookup_date < historic_start_date:
    visitas_lookup_date = historic_start_date

df_maestro_visitas = (
    df_maestro_visitas.select(
        F.col("cliente_id").alias("cliente_comparacion_id"),
        F.col("ruta_id"),
        F.col("fecha_visita_dt").alias("fecha_pedido_dt"),
        F.col("hora_inicio_visita_ts").alias("hora_inicio_visita_comparacion_ts"),
        F.col("hora_fin_visita_ts").alias("hora_fin_visita_comparacion_ts"),
        F.col("latitud_cliente_val"),
        F.col("longitud_cliente_val"),
    )
    .where(
        (F.col("latitud_cliente_val").isNotNull())
        & (F.col("latitud_cliente_val") != 0)
        & (F.col("longitud_cliente_val").isNotNull())
        & (F.col("longitud_cliente_val") != 0)
    )
    .where(F.col("fecha_pedido_dt") >= visitas_lookup_date)
)

# Al hacer este join va a resultar en muchas filas (de cada visita de la ruta del día) por cada pedido
# Hacemos inner join para eliminar filas que no se van a poder evaluar y mejorar el performance
pedidos_plus_df = pedidos_plus_df.join(
    df_maestro_visitas,
    on=["ruta_id", "fecha_pedido_dt"],
    how="inner",
)

# Eliminamos las filas donde el cliente de la compra y la visita sean el mismo
pedidos_plus_df = pedidos_plus_df.where(
    F.col("cliente_id") != F.col("cliente_comparacion_id")
)

# COMMAND ----------

# Ahora calculamos la diferencia entre la hora del pedido y las horas de visita de cada cliente de la ruta
pedidos_plus_df = pedidos_plus_df.withColumn(
    "diferencia_inicio_visita_val",
    (
        F.col("hora_creacion_local_ts").cast("long")
        - F.col("hora_inicio_visita_comparacion_ts").cast("long")
    )
    / 60,  # converts result to minutes
).withColumn(
    "diferencia_fin_visita_val",
    (
        F.col("hora_creacion_local_ts").cast("long")
        - F.col("hora_fin_visita_comparacion_ts").cast("long")
    )
    / 60,  # converts result to minutes
)
pedidos_plus_df = pedidos_plus_df.withColumn(
    "diferencia_visita_mas_reciente_minutos_val",
    F.least(
        F.abs(F.col("diferencia_inicio_visita_val")),
        F.abs(F.col("diferencia_fin_visita_val")),
    ),
)
# Filtramos el dataframe para solo quedarnos con la visita más cercana temporalmente
JOIN_PK = [
    "cliente_id",
    "fecha_pedido_dt",
    "motivo_pedido_cd",
    "hora_creacion_local_ts",
]

pedidos_plus_df = pedidos_plus_df.withColumn(
    "visita_mas_cercana_diferencia_tiempo_val",
    F.row_number().over(
        Window.partitionBy(*JOIN_PK).orderBy(
            "diferencia_visita_mas_reciente_minutos_val"
        )
    ),
).where(F.col("visita_mas_cercana_diferencia_tiempo_val") == 1)

# COMMAND ----------

# Ahora calculamos la distancia del cliente que hizo el pedido con respecto a
# la visita más cercana temporalmente
pedidos_visitas_df = get_geo_distance(
    pedidos_plus_df,
    "latitud_val",
    "longitud_val",
    "latitud_cliente_val",
    "longitud_cliente_val",
)
# Filtramos y nos quedamos con las columnas relevantes para el join siguiente
pedidos_visitas_df = pedidos_visitas_df.select(
    "fecha_pedido_dt",
    "cliente_id",
    "motivo_pedido_cd",
    "hora_creacion_local_ts",
    "distancia_visita_mas_reciente_metros_val",
    "diferencia_visita_mas_reciente_minutos_val",
    "hora_inicio_visita_comparacion_ts",
    "hora_fin_visita_comparacion_ts",
)

# COMMAND ----------

df_facturacion = null_safe_join(df_facturacion, pedidos_visitas_df, JOIN_PK, "left")

# COMMAND ----------

# Cargamos la clasificación de villano y saludable
# Usamos un groupby para asegurar que la llave primaria es única
# Esta lógica la dejamos pausada porque es muy pesado

df_facturacion_b2b = df_facturacion_b2b.select(
    "cliente_id",
    "fecha_pedido_dt",
    "motivo_pedido_cd",
    "clasificacion_saludable_villano_txt",
)
df_facturacion_b2b = df_facturacion_b2b.groupBy(
    "cliente_id",
    "fecha_pedido_dt",
    "motivo_pedido_cd",
).agg(
    F.max("clasificacion_saludable_villano_txt").alias(
        "clasificacion_saludable_villano_txt"
    )
)

JOIN_PK = ["cliente_id", "fecha_pedido_dt", "motivo_pedido_cd"]

df_facturacion = null_safe_join(df_facturacion, df_facturacion_b2b, JOIN_PK, "left")

# COMMAND ----------

# Ahora hacemos los cálculos de todas las columnas que hemos hecho join y determinamos la clasificación

# Calculamos la diferencia de tiempo entre la visita y el pedido
df_facturacion = df_facturacion.withColumn(
    "diferencia_inicio_visita_val",
    (
        F.col("hora_creacion_local_ts").cast("long")
        - F.col("hora_inicio_visita_ts").cast("long")
    )
    / 60,  # converts result to minutes
).withColumn(
    "diferencia_fin_visita_val",
    (
        F.col("hora_creacion_local_ts").cast("long")
        - F.col("hora_fin_visita_ts").cast("long")
    )
    / 60,  # converts result to minutes
)
# Flageamos los pedidos que fueron efectuados en el rango de tiempo
df_facturacion = df_facturacion.withColumn(
    "pedido_en_tiempo_de_visita_flag",
    F.when(
        (
            (F.abs("diferencia_inicio_visita_val") <= time_range_minutes_same_client)
            | (F.abs("diferencia_fin_visita_val") <= time_range_minutes_same_client)
        ),
        F.lit(1),
    ).otherwise(F.lit(0)),
)
# Flageamos los pedidos que fueron efectuados en horario nocturno. Para ello asumiremos
#  que el horario nocturno es de 7PM a 7AM.
df_facturacion = df_facturacion.withColumn(
    "pedido_en_horario_nocturno_flag",
    F.when(
        (
            (F.hour(F.col("hora_creacion_local_ts")) >= 19)
            | (F.hour(F.col("hora_creacion_local_ts")) <= 6)  # abarca hasta 6:59:59 AM
        ),
        F.lit(1),
    ).otherwise(F.lit(0)),
)


# COMMAND ----------

# Clasificamos los pedidos según las reglas de RTM
df_facturacion = df_facturacion.withColumn(
    "subclasificacion_pedido_txt",
    F.when(
        # Los motivos de pedido raros o sin motivo de pedido quedan como "Otros"
        (
            ~(
                F.col("motivo_pedido_cd").isin(
                    ["MC1", "CAP", "PWST", "DER", "FAC", "YAL", "ONE", "YOP", "OCD"]
                )
            )
            | (F.col("motivo_pedido_cd").isNull())
        ),
        F.concat(F.lit("Otro-motivo_pedido_no_clasificado")),
    )
    .when(
        # Clasifica primero los motivos MC1 CAP y PWST entre presencial y remoto
        F.col("motivo_pedido_cd").isin(["MC1", "CAP", "PWST"]),
        F.when(
            F.col("visita_presencial_flag") == 1,
            F.concat(F.lit("Presencial-"), F.col("motivo_pedido_cd")),
        ).otherwise(F.concat(F.lit("Remoto-"), F.col("motivo_pedido_cd"))),
    )
    .otherwise(
        F.when(
            # Clasificamos los motivos DER y FAC como Telsell
            F.col("motivo_pedido_cd").isin(["DER", "FAC"]),
            F.concat(F.lit("Telsell-"), F.col("motivo_pedido_cd")),
        ).otherwise(
            # Este otherwise evalúa todos los otros motivo_pedido_cd
            # Ahora sí empezamos con la clasificación de Autonomía
            F.when(
                (
                    # Los villanos los contamos como asistidos
                    (F.col("clasificacion_saludable_villano_txt") == "villano")
                ),
                F.lit("Asistido-villano"),
            )
            .when(
                (
                    # El pedido fue en horario “laboral” de 7:00 a 19:00?
                    (F.col("pedido_en_horario_nocturno_flag") == 1)
                ),
                F.lit("Autónomo-horario_nocturno"),
            )
            .otherwise(
                # El EV visitó al tendero en un rango de +-15 minutos de la hora del pedido?
                F.when(
                    (F.col("pedido_en_tiempo_de_visita_flag") == 1)
                    & (F.col("visita_presencial_flag") == 1),
                    F.lit("Asistido-visitado_presencial"),
                )
                .when(
                    (F.col("pedido_en_tiempo_de_visita_flag") == 1)
                    & (F.col("visita_presencial_flag") == 0),
                    F.lit("Asistido-visitado_remoto"),
                )
                .otherwise(
                    # Usamos la visita más próxima temporalmente a otro cliente de la hora del pedido
                    F.when(
                        # La visita al otro PDV fue en un rango de menos de 10 minutos y el otro PDV está a menos de 200 metros
                        (
                            F.col("diferencia_visita_mas_reciente_minutos_val")
                            <= time_range_minutes_closest_visit
                        )
                        & (
                            F.col("distancia_visita_mas_reciente_metros_val")
                            <= distance_range_meters_closest_visit
                        ),
                        F.lit("Asistido-visita_otro_cliente_cercana"),
                    )
                    .when(
                        # La visita al otro PDV fue en un rango de más de 10 minutos
                        (
                            F.col("diferencia_visita_mas_reciente_minutos_val")
                            > time_range_minutes_closest_visit
                        ),
                        # Si es Domingo es autónomo sino indeterminado
                        F.when(
                            F.dayofweek(F.col("fecha_pedido_dt")) == 1,
                            F.lit("Autónomo-domingo"),
                        ).otherwise(F.lit("Indeterminado-sin_visita_cercana")),
                    )
                    .otherwise(
                        # La visita al otro PDV fue en un rango de menos de 10 minutos y el otro PDV está a más de 200 metros
                        F.lit("Autónomo-visita_lejana_a_la_vez")
                    )
                )
            )
        )
    ),
)

df_facturacion = df_facturacion.withColumn(
    "clasificacion_pedido_txt",
    # Split string by - and get first element
    F.split(F.col("subclasificacion_pedido_txt"), "-")[0],
)

# COMMAND ----------

# Ahora metemos todas las columnas nuevas al DataFrame original
df_fact_completo = df_fact_completo.join(
    df_facturacion,
    on=["factura_id", "fecha_pedido_dt", "motivo_pedido_cd", "cliente_id", "ruta_id"],
    how="left",
)

# COMMAND ----------

# Guardamos la tabla con fecha de ejecución

df_fact_completo = df_fact_completo.withColumn(
    "fecha_ejecucion_dt", F.lit(get_current_date_str())
)

path_core_facturas = resolve_full_table_path(maestro_facturacion)
print(f"Writing {maestro_facturacion} in {path_core_facturas}")

write_to_datalake(
    df_fact_completo,
    (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
        .option("overwriteSchema", "true")
        # .option("mergeSchema", "true")
        # .option("replaceWhere", f"fecha_ejecucion_dt == '{get_current_date_str()}'")
        # .partitionBy("fecha_ejecucion_dt")
    ),
    full_table_name=maestro_facturacion,
    full_table_path=path_core_facturas,
    retention_days=7,
)
