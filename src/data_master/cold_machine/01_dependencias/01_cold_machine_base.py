# Databricks notebook source
# COMMAND ----------

import pyspark.sql.functions as F
import pyspark.sql.types as T

from src.project import task_init
from delta.tables import DeltaTable
from src.utils.logging_config import get_logger
from pyspark.sql.utils import AnalysisException

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake

# COMMAND ----------
logger = get_logger(__name__)
spark, dbutils, conf, docs = task_init()

#variables generales
BRONZE_CATALOG = conf.bronze_catalog
fecha_ejecucion_dt = get_current_date_str()
country_manual_config = conf.country_cold_machine  # tipo: ojo esta variale esta en el conf, donde coloco varias configuraciones.

# tabla de entrada bronze
MANUAL_LOAD_TABLE = conf.bronze.tables.carga_manual
MOV_COLD_MACHINE_O = conf.silver.tables.mov_equipo_frio # es esta commercial_${dls.env}.equipo_frio_public.historico_movimiento_coolers
MOV_COLD_MACHINE_N = conf.silver.tables.equipo_frio_movimientos # silver_dev.equipo_frio.movimientos_equipo_frio

equi_table = f"{BRONZE_CATALOG}.sap_integration.equi"
equz_table = f"{BRONZE_CATALOG}.sap_integration.equz"
eqbs_table = f"{BRONZE_CATALOG}.sap_integration.eqbs"
ausp_table = f"{BRONZE_CATALOG}.sap_integration.ausp"
iloa_table = f"{BRONZE_CATALOG}.sap_integration.iloa"
zdatos_equipos_table = f"{BRONZE_CATALOG}.sap_integration.zdatos_equipos"

# Tabla de salida en Silver
silver_full_table_name = conf.silver.tables.equipo_frio_base

# Te puedes borrar todos estos print si quieres son por gusto elige printear como quieras lo que quieras
logger.info("Fecha de ejecución: %s", fecha_ejecucion_dt)
logger.info("Tabla de destino: %s", silver_full_table_name)

# COMMAND ----------
# segmento temporal en dado caso aun no exista el historal de,
# fechas de asignacion 
# Intenta leer la tabla actual si es que existe, sino, fuerza el full_run
try:
    # Intenta leer la tabla por si no existe
    df_movimientos_equipo_frio = DeltaTable.forName(
        spark, MOV_COLD_MACHINE_N
    )    
    table_exist = True
except AnalysisException:
    print(
        f"La tabla {MOV_COLD_MACHINE_N} no existe. Se forzará leer la tabla viejita"
    )    
    table_exist = False

if table_exist:
    MOV_COLD_MACHINE_H = MOV_COLD_MACHINE_N
else:
    MOV_COLD_MACHINE_H = MOV_COLD_MACHINE_O

logger.info("tabla a usar: %s", MOV_COLD_MACHINE_H)
# COMMAND ----------

final_schema = T.StructType([
    T.StructField("equipo_id", T.StringType(), True),
    T.StructField("serie_id", T.StringType(), True),
    T.StructField("material_id", T.StringType(), True),
    T.StructField("equipo_cd", T.IntegerType(), True),
    T.StructField("maquina_cd", T.StringType(), True),
    T.StructField("activo_fijo_id", T.StringType(), True),
    T.StructField("sociedad_de_ventas_id", T.StringType(), True),
    T.StructField("stock_cd", T.StringType(), True),
    T.StructField("almacen_equipo_id", T.StringType(), True),
    T.StructField("cliente_id", T.StringType(), True),
    T.StructField("anho_de_fabricacion", T.StringType(), True),
    T.StructField("clase_equipo_cd", T.StringType(), True),
    T.StructField("status_cuarentena_cd", T.StringType(), True),
    T.StructField("imagen_cd", T.StringType(), True),
    T.StructField("marca_cd", T.StringType(), True),
    T.StructField("modelo_id", T.StringType(), True),
    T.StructField("situacion_cd", T.StringType(), True),
    T.StructField("situacion_en_bodega_cd", T.StringType(), True),
    T.StructField("contrato_status_cd", T.StringType(), True),
    T.StructField("status_equipo_cd", T.StringType(), True),
    T.StructField("plan_colocacion_cd", T.StringType(), True),
    T.StructField("responsable_cooler_id", T.StringType(), True),
    T.StructField("tipo_responsable_cd", T.StringType(), True),
    T.StructField("fecha_inicio_asignacion_dt", T.DateType(), True),
    T.StructField("fecha_ejecucion_dt", T.DateType(), True),
    T.StructField("country_cd", T.DateType(), True),
])

# COMMAND ----------

def field_nulls(df):
    """
    Reemplaza valores nulos en un DataFrame de forma genérica según el tipo de dato:
    - StringType -> ""
    - IntegerType, LongType -> 0
    - DoubleType, FloatType -> 0.0
    - BooleanType -> False
    - DateType, TimestampType -> "1900-01-01"
    """
    fill_map = {}
    for field in df.schema.fields:
        dtype = field.dataType
        if isinstance(dtype, T.StringType):
            fill_map[field.name] = ""
        elif isinstance(dtype, (T.IntegerType, T.LongType)):
            fill_map[field.name] = 0
        elif isinstance(dtype, (T.DoubleType, T.FloatType)):
            fill_map[field.name] = 0.0
        elif isinstance(dtype, T.BooleanType):
            fill_map[field.name] = False
        #elif isinstance(dtype, (T.DateType, T.TimestampType)):
        #    fill_map[field.name] = "1900-01-01"

    return df.fillna(fill_map)

# COMMAND ----------

def process_manual_bronze_table(table_name, schema, execution_date):
    """
    Lee la tabla bronze de carga manual, aplica las transformaciones y la devuelve como DataFrame.
    """
    logger.info("Procesando tabla bronze de carga manual: %s", table_name)
    df = spark.table(table_name)

    # Aplicar transformaciones de limpieza y formato (lpad)
    transformed_df = df.select(
        F.lpad(F.col("equipo_id"), 18, "0").alias("equipo_id"),
        F.lpad(F.col("serie_id"), 18, "0").alias("serie_id"),
        F.col("material_id"),
        F.col("equipo_cd").cast("integer"),
        F.col("maquina_cd"),
        F.lpad(F.col("activo_fijo_id"), 12, "0").alias("activo_fijo_id"),
        F.col("sociedad_de_ventas_id"),
        F.col("stock_cd"),
        F.col("almacen_equipo_id"),
        F.lpad(F.col("cliente_id"), 10, "0").alias("cliente_id"),
        F.col("anho_de_fabricacion"),
        F.col("clase_equipo_cd"),
        F.col("status_cuarentena_cd"),
        F.col("imagen_cd"),
        F.col("marca_cd"),
        F.col("modelo_id"),
        F.col("situacion_cd"),
        F.col("situacion_en_bodega_cd"),
        F.col("contrato_status_cd"),
        F.col("status_equipo_cd"),
        F.col("plan_colocacion_cd"),
        F.col("responsable_cooler_id"),
        F.col("tipo_responsable_cd"),
        F.col("fecha_inicio_asignacion_dt").cast("date"),
        F.col("fecha_lectura_dt").alias("fecha_ejecucion_dt"),
        F.col("pais_cd").alias("country_cd")
    )

    # Asegurar que el DataFrame final se ajuste exactamente al esquema definido
    for field in schema.fields:
        if field.name not in transformed_df.columns:
            transformed_df = transformed_df.withColumn(field.name, F.lit(None).cast(field.dataType))

    return transformed_df.select(schema.fieldNames())

# COMMAND ----------
def process_sap_data(schema):
    """
    Genera el maestro de equipos a partir de las tablas bronze de SAP.
    """
    logger.info("Iniciando procesamiento de datos desde SAP...")

    # cargo las tablas bronzes
    machine_base = spark.table(equi_table).select(
        F.col("EQUNR"),
        F.col("SERNR"),
        F.col("INVNR"),
        F.col("MATNR"),
        F.col("EQTYP"),
        F.col("EQART")        
    )

    machine_base_middle = spark.table(equz_table).select(
        F.col("EQUNR"),
        F.col("ILOAN")
    )

    machine_technical_data = spark.table(iloa_table).select(
        F.col("ILOAN"),
        F.col("ANLNR"),
        F.col("BUKRS"),
        F.col("integration_country_cd").alias("country_cd")
    )

    machine_assign_client = spark.table(eqbs_table).select(
        F.col("EQUNR"),
        F.col("LBBSA"),
        F.col("B_LAGER"),
        F.col("SOBKZ"),
        F.col("KUNNR"),
        F.col("B_WERK")
    )

    machine_character = spark.table(ausp_table).select(
        F.col("OBJEK").alias("EQUNR"),
        F.col("ATINN"),
        F.col("ATWRT")
    )

    machine_character_detail = spark.table(zdatos_equipos_table).select(
        F.col("ATINN"),
        F.col("ATWRT"),
        F.col("ATWTB"),
        F.col("ATNAM")
    )

    history_assing_cd = spark.table(MOV_COLD_MACHINE_H).select(
        F.col("equipo_id").alias("EQUNR"),
        F.col("serie_id").alias("SERNR"),
        F.col("material_id").alias("MATNR"),        
        F.col("fecha_inicio_asignacion_dt")
    ).where(F.col("ultima_asignacion_flag") == "1")

    # genero la informacio basica, con las bronzes.
    equipos_basic_info_df = (
        machine_base
        .join(
            machine_base_middle,
            on=["EQUNR"],
            how="inner",
        )
        .join(
            machine_technical_data,
            on=["ILOAN"],
            how="inner",
        )
        .join(
            machine_assign_client,
            on=["EQUNR"],
            how="inner",
        )
    )
    
    # obtengo adicional informacion de los equipos
    equipos_additional_info_pk_df = (
        machine_base.join(
            machine_character,
            on=["EQUNR"],
            how="inner",
        )
    )   

    # obtengo adicional informacion de los equipos esto es para características basada en ATINN
    equipos_additional_info_df = (
        equipos_additional_info_pk_df.join(
            machine_character_detail,
            on=["ATINN", "ATWRT"],
            how="left",
        )
    )

    # el valor del AUSP_CAB_ANO_FABRICACION, se encuentra en la ausp, y no se mantiene en la zdatos_equipos
    # a si que cuando el ATINN en la ausp es 0000000829 tomo el valoro que tiene en la asup, solamente ese registro 
    # veo que me faltaba.
    equipos_additional_info_df =(
        equipos_additional_info_df
        .withColumn(
            "ATWTB",
            F.when(F.col("ATINN") == "0000000829", F.col("ATWRT"))
        .otherwise(F.col("ATWTB"))
        ).withColumn(
            "ATNAM",
            F.when(F.col("ATINN") == "0000000829", F.lit("AUSP_CAB_ANO_FABRICACION"))
        .otherwise(F.col("ATNAM"))
        )
    ) 

    # mapeo las caracteristicas que realmente necesito. y se agrega el rename, 
    # nico y sus genialidades. :)
    char_map = {
        "anho_de_fabricacion": "AUSP_CAB_ANO_FABRICACION",
        "clase_equipo_cd": "CAB_CLASE",
        "status_cuarentena_cd": "CAB_EQ_STA_CUARENTENA",
        "imagen_cd": "CAB_IMAGEN",
        "marca_cd": "CAB_MARCA",
        "modelo_id": "CAB_MODELO",
        "situacion_cd": "CAB_SITUACION",
        "situacion_en_bodega_cd": "CAB_SITUACION_BODEGA",
        "contrato_status_cd": "CAB_STATUS_CONTRATO",
        "status_equipo_cd": "CAB_STATUS_EQUIPO",
        "plan_colocacion_cd": "CAB_PLAN_COLOCACION"
    }

    required_char_ids = list(char_map.values())    

    #filtro los atributos que necesitamos. con la lista anterior
    equipos_additional_info_df = (
        equipos_additional_info_df.where(
            F.col("ATNAM").isin(required_char_ids)
        )
    )

    attributes_df = (
        equipos_additional_info_df.select(
            F.col("EQUNR"),
            F.col("ATINN"),
            F.col("ATNAM"),
            F.coalesce(F.col("ATWTB"), F.col("ATWRT")).alias("valor_caracteristica")
        )
    ).where(
        F.col("valor_caracteristica").isNotNull()
    )

    pivoted_df = attributes_df.groupBy("EQUNR").pivot("ATNAM", required_char_ids).agg(F.first("valor_caracteristica"))    

    attrs_df = (
        equipos_basic_info_df
        .join(pivoted_df, 
              on="EQUNR", 
              how="left"
            )
    )

    # -- agrego la fecha de asingacion, que luego ya en la ultima task se actualiza
    attrs_df = (
        attrs_df
        .join(history_assing_cd,
              on=["EQUNR","SERNR","MATNR"], 
              how="left"
        )
    ) 

    # --- Parte 2: Enriquecimiento y formato final ---
    final_df_with_new_fields = attrs_df.withColumn(
        "tipo_responsable_cd",
        F.when((F.col("KUNNR").isNotNull()) & (F.col("KUNNR") != ""), "Cliente").otherwise("Oficina")
    ).withColumn(
        "responsable_cooler_id",
        F.when((F.col("KUNNR").isNotNull()) & (F.col("KUNNR") != ""), F.col("KUNNR")).otherwise(F.col("B_WERK"))
    )

    select_exprs = [
        F.col("EQUNR").alias("equipo_id"), 
        F.col("SERNR").alias("serie_id"), 
        F.col("MATNR").alias("material_id"),
        F.col("EQTYP").cast("integer").alias("equipo_cd"), 
        F.col("EQART").alias("maquina_cd"),
        F.col("ANLNR").alias("activo_fijo_id"), 
        F.col("BUKRS").alias("sociedad_de_ventas_id"),
        F.col("LBBSA").alias("stock_cd"), 
        F.col("B_LAGER").alias("almacen_equipo_id"),
        F.col("KUNNR").alias("cliente_id"),
        F.col("responsable_cooler_id"),
        F.col("tipo_responsable_cd"),
        F.col("fecha_inicio_asignacion_dt"),
        F.to_date(F.lit(fecha_ejecucion_dt)).alias("fecha_ejecucion_dt"),
        F.col("country_cd")
    ]

    # esta seccion renombra los campos que se tienen definidos en la lista superior
    for target_alias, source_col in char_map.items():
        if source_col in final_df_with_new_fields.columns:
            select_exprs.append(F.col(source_col).alias(target_alias))
        else:
            select_exprs.append(F.lit(None).cast(T.StringType()).alias(target_alias))

    final_sap_df = final_df_with_new_fields.select(*select_exprs)

    return final_sap_df.select(schema.fieldNames())

# COMMAND ----------
# aqui hago la separacion de que fuente tomar, 
# Países con carga manual
paises_manual = [
    country_code.upper()
    for country_code, config in country_manual_config.items()
    if config.get("manuality") is True
]

# Países con carga SAP
paises_sap = [
    country_code.upper()
    for country_code, config in country_manual_config.items()
    if config.get("manuality") is False
]

# pongo en mayuscula las sigas de los paises, para agrearlos al filtro
paises_manual = [country.upper() for country in paises_manual]
paises_sap = [country.upper() for country in paises_sap]

logger.info("Paises con carga manual prioritaria: %s", paises_manual)
logger.info("Paises con carga SAP: %s", paises_sap)

df_manual = (
    process_manual_bronze_table(MANUAL_LOAD_TABLE, final_schema, fecha_ejecucion_dt)
    .filter(F.col("country_cd").isin(paises_manual))
)

df_sap = (
    process_sap_data(final_schema)
    .filter(F.col("country_cd").isin(paises_sap))
)

df_coldmachine_full = df_manual.unionByName(df_sap)

#quito null de los campos. en el dataframe. para que vaya mas limpia la data en la silver
df_coldmachine_full = field_nulls(df_coldmachine_full)

# COMMAND ----------
# Solo procesamos países definidos en el diccionario
# Lista para acumular las tablas exitosas
tablas_escritas = []

for pais, config in country_manual_config.items():

    if not config.get("sales_org"):  # Si está vacío o no existe, lo salta
        continue

    try:
        pais_df = df_coldmachine_full.where(F.col("country_cd") == pais.upper())

        if not pais_df.isEmpty():
            table_name_pais = f"{silver_full_table_name}_{pais.lower()}"
            path_pais = resolve_full_table_path(table_name_pais)

            logger.info(f"Procesando país: {pais}, destino: {table_name_pais}")

            # configuramos el guardado
            writer_placeholder = (
                DataFrameWriterPlaceholder()
                .mode("overwrite")
                .option("mergeSchema", "true")
                .option("partitionOverwriteMode", "dynamic")
                .partitionBy("fecha_ejecucion_dt")
            )

            # vamos a guardar la data, de los excels
            write_to_datalake(
                df=pais_df,
                writer_placeholder=writer_placeholder,
                full_table_name=table_name_pais,
                full_table_path=path_pais,
            )

            logger.info(f"✅ Escritura completada para país: {pais}")
            spark.sql(f"OPTIMIZE {table_name_pais}")  # Optimize post escritura lo hace el gran Renzo :)
            
            # Acumular tabla para la vista
            tablas_escritas.append(f"SELECT * FROM {table_name_pais}")

        else:
            logger.warning(f"⚠️ No hay datos para el país: {pais}, se omite escritura.")

    except Exception as e:
        logger.error(f"❌ Error al procesar país: {pais}", exc_info=True)
        raise e

# COMMAND ----------
# Crear vista final unificada eso me sirve para tener la siguiente task y actualizar movimientos
if tablas_escritas:
    union_query = "\nUNION ALL\n".join(tablas_escritas)
    spark.sql(f"""
        CREATE OR REPLACE VIEW {silver_full_table_name} AS
        {union_query}
    """)
    logger.info(f"✅ Vista {silver_full_table_name} creada con {len(tablas_escritas)} tablas.")
else:
    logger.warning("⚠️ No se creó la vista porque no se escribieron tablas.")