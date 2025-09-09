# Databricks notebook source
# COMMAND ----------
import pyspark.sql.functions as F

from pyspark.sql.window import Window
from delta.tables import DeltaTable
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pyspark.sql.utils import AnalysisException
from pycoritas.utils.pyspark import latest_by_partition
from src.utils.portfolio_b2b import clean_main_routes
from pycoritas.connectors.datalake import write_to_datalake
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, MapType, DecimalType, BooleanType
from src.project import task_init

# COMMAND ----------
spark, _, conf, docs = task_init()
# COMMAND ----------
DATA_LAKE_URI = conf.dls.dls_uri
MAESTRO_CLIENTE = conf.silver.tables.maestro_clientes
BRONZE_CATALOG = conf.bronze_catalog

INTEGRATIONS_CATALOG = conf.integrations_catalog
LOYALTY_MEMBERS = conf.silver.tables.loyalty_members
CONF_PAISES = conf.bronze.tables.config_pais

country_cd = conf.country_cd.upper()

dsd_vc_vp_table = f"{BRONZE_CATALOG}.sap_integration.dsd_vc_vp_{country_cd.lower()}"
knvv_table = f"{BRONZE_CATALOG}.sap_integration.knvv"
kna1_table = f"{BRONZE_CATALOG}.sap_integration.kna1"
tvko_table = f"{BRONZE_CATALOG}.sap_integration.tvko"
knkk_table = f"{BRONZE_CATALOG}.sap_integration.knkk"
bsid_table = f"{BRONZE_CATALOG}.sap_integration.bsid"
ausp_table = f"{BRONZE_CATALOG}.sap_integration.ausp"
t005u_table = f"{BRONZE_CATALOG}.sap_integration.t005u"
t005h_table = f"{BRONZE_CATALOG}.sap_integration.t005h"
t016t_table = f"{BRONZE_CATALOG}.sap_integration.t016t"
tbrct_table = f"{BRONZE_CATALOG}.sap_integration.tbrct"
tvv2t_table = f"{BRONZE_CATALOG}.sap_integration.tvv2t"
tvv3t_table = f"{BRONZE_CATALOG}.sap_integration.tvv3t"
tvv4t_table = f"{BRONZE_CATALOG}.sap_integration.tvv4t"
tvv5t_table = f"{BRONZE_CATALOG}.sap_integration.tvv5t"
tvkbt_table = f"{BRONZE_CATALOG}.sap_integration.tvkbt"
t171t_table = f"{BRONZE_CATALOG}.sap_integration.t171t"
y1922_table = f"{BRONZE_CATALOG}.sap_integration.y1922"
y0437_table = f"{BRONZE_CATALOG}.sap_integration.y0437"
y0436_table = f"{BRONZE_CATALOG}.sap_integration.y0436"
tvtwt_table = f"{BRONZE_CATALOG}.sap_integration.tvtwt"
tvkot_table = f"{BRONZE_CATALOG}.sap_integration.tvkot"
tvgrt_table = f"{BRONZE_CATALOG}.sap_integration.tvgrt"
adr2_table = f"{BRONZE_CATALOG}.sap_integration.adr2"
knb1_table = f"{BRONZE_CATALOG}.sap_integration.knb1"
y2326_table = f"{BRONZE_CATALOG}.sap_integration.y2326"

segmentacion_digital_table = conf.silver.tables.segmentacion_digital
equipo_frio_table = f"{conf.silver.tables.equipo_frio_actualizacion}_{country_cd.lower()}"

data_enrollment = conf.mongo_sync.data_enrollment
data_integration_contact_phone = conf.mongo_sync.data_integration_contact_phone


# COMMAND ----------
maestro_clientes_visita = (
    spark.table(dsd_vc_vp_table)
    .groupBy(
        F.col("sales_org").alias("organizacion_de_ventas"),
        F.col("KUNNR").alias("client_id"),
        F.col("route").alias("external_id"),
    )
    .agg(
        F.concat_ws(
            "",
            F.max(F.when(F.col("monday") == "X", "L").otherwise("")),
            F.max(F.when(F.col("tuesday") == "X", "M").otherwise("")),
            F.max(F.when(F.col("wednesday") == "X", "R").otherwise("")),
            F.max(F.when(F.col("thursday") == "X", "J").otherwise("")),
            F.max(F.when(F.col("friday") == "X", "V").otherwise("")),
            F.max(F.when(F.col("saturday") == "X", "S").otherwise("")),
            F.max(F.when(F.col("sunday") == "X", "D").otherwise("")),
        ).alias("plan_visitas_frecuencia_cd")
    )
    .distinct()
)

# main_routes_df
maestro_clientes_comercial = latest_by_partition(
    spark.table(knvv_table).select(
        F.col("KUNNR").alias("client_id"),
        F.col("BZIRK").alias("external_id"),
        F.col("VKORG").alias("organizacion_de_ventas"),
        F.col("KALKS").alias("customerSchema"),
        F.col("KONDA").alias("priceGroup"),
        F.col("KVGR1").alias("group1"),
        F.col("KVGR2").alias("canal_cd"),
        F.col("KVGR3").alias("subcanal_cd"),
        F.col("KVGR4").alias("mercado_cd"),
        F.col("KVGR5").alias("etiqueta_cd"),
        F.col("PLTYP").alias("priceList"),
        F.col("SPART").alias("sector_cd"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
        F.col("VKGRP").alias("ruta_supervisor_id"),
        F.col("VTWEG").alias("canal_de_distribucion_cd"),
        F.col("VWERK").alias("centro_suministrador_id"),
        F.col("ZTERM").alias("paymentCondition"),
        F.col("KLABC").alias("clasificacion_abc_cd"),
        F.substring(F.col("ZTERM"), -2, 2).cast("int").alias("credit_days_val"),
        F.col("fecha_ejecucion"),
        F.col("AUFSD").alias("bloqueo_central_alternativo_cd"),
        F.col("LOEVM").alias("peticion_borrado_central_alternativo_flag"),
        F.col("KLABC").alias("clasificacion_abc"),
    ),
    filter="fecha_ejecucion",
    partition="client_id",
    drop_filter=False,
)

# Keep only the main route
maestro_clientes_visita = clean_main_routes(
    maestro_clientes_visita, maestro_clientes_comercial
)

# For some cases in perú the client might not exist in dsd_vc_vp
# In other words there might be clients who do not have a plan or visit list
if country_cd == "PE":
    missing_commercial_df = (
        maestro_clientes_comercial.join(
            maestro_clientes_visita.select(
                "client_id", "organizacion_de_ventas", "external_id"
            ),
            on=["client_id", "organizacion_de_ventas"],
            how="left_anti",
        )
        .withColumn("plan_visitas_frecuencia_cd", F.lit(None).cast("string"))
        .drop("fecha_ejecucion")
    )

    maestro_clientes_visita = maestro_clientes_visita.unionByName(missing_commercial_df)


# Clients that were found in KNVV
maestro_clientes_visita_match_df = maestro_clientes_visita.filter(
    F.col("oficina_de_ventas_id").isNotNull()
)
# Clients that were not found in KNVV
maestro_clientes_visita_no_match_df = (
    maestro_clientes_visita.filter(F.col("oficina_de_ventas_id").isNull())
    .select(
        F.col("client_id"),
        F.col("external_id"),
        F.col("organizacion_de_ventas"),
        F.col("plan_visitas_frecuencia_cd"),
    )
    .join(
        maestro_clientes_comercial.drop("external_id", "fecha_ejecucion"),
        ["client_id", "organizacion_de_ventas"],
        "inner",
    )
)

organizaciones_activas_df = (
    spark.table(f"{BRONZE_CATALOG}.capullo.config_impuestos")
    .filter(F.col("pais") == country_cd)
    .select(F.col("organización_venta").alias("organizacion_de_ventas"))
    .distinct()
)

maestro_clientes_inactivos_df = (
    maestro_clientes_comercial.join(
        maestro_clientes_visita,
        ["client_id"],
        "left_anti",
    )
    .join(organizaciones_activas_df, "organizacion_de_ventas", "inner")
    .withColumn("plan_visitas_frecuencia_cd", F.lit(None))
    .drop("fecha_ejecucion")
)

maestro_clientes_visita = (
    maestro_clientes_visita_match_df.unionByName(maestro_clientes_visita_no_match_df)
    .unionByName(maestro_clientes_inactivos_df)
    .withColumnRenamed("client_id", "cliente_id")
    .withColumnRenamed("external_id", "ruta_id")
    .withColumnRenamed("organizacion_de_ventas", "organizacion_de_ventas_id")
    .withColumn("frecuencia_flag", F.col("plan_visitas_frecuencia_cd").isNotNull())
)

maestro_clientes_general = (
    spark.table(kna1_table)
    .filter((F.col("LAND1") == country_cd))
    .select(
        F.col("LAND1").alias("pais_cd"),
        F.col("LOEVM").alias("peticion_borrado_central_flag"),
        F.col("NAME1").alias("nombre_comercial_txt"),
        F.col("NAME2").alias("nombre_encargado_txt"),
        F.col("REGIO").alias("region_cd"),
        F.col("STCD1").alias("documento_fiscal_1_txt"),
        F.col("STCD2").alias("fiscalCode2"),
        F.col("STCD3").alias("fiscalCode3"),
        F.col("STCD4").alias("fiscalCode4"),
        F.col("STCD5").alias("fiscalCode5"),
        F.col("STRAS").alias("direccion_txt"),
        F.col("KUNNR").alias("cliente_id"),
        F.col("KATR8"),
        F.col("KATR7"),
        F.to_date(F.col("ERDAT"), "yyyyMMdd").alias("fecha_creacion_dt"),
        F.col("AUFSD").alias("bloqueo_central_cd"),
        F.col("ADRNR"),
        F.col("BRSCH").alias("ramo_cat"),
        F.col("BRAN1"),
        F.col("CITYC").alias("municipio_cd"),
        F.col("PEQUIP").alias("equipo_frio_puertas_qty"),
        F.col("J_1KFTIND").alias("industria_cat"),
    )
)

# COMMAND ----------
sociedad_ventas_df = spark.table(tvko_table).select(
    F.col("VKORG").alias("organizacion_de_ventas_id"),
    F.col("BUKRS").alias("sociedad_de_ventas_id"),
)

control_credito = spark.table(knkk_table).select(
    F.col("KUNNR").alias("cliente_id"),
    F.col("KKBER").alias("segmento_credito"),
    F.col("KLIMK").cast(DecimalType(10, 2)).alias("credito_limite"),
    F.col("SKFOR").cast(DecimalType(10, 2)).alias("credito_usado"),
)

segmento_credito = spark.table(
    f"{BRONZE_CATALOG}.capullo.segmen_credits_modern"
).select(
    F.col("organizacion_de_ventas").alias("organizacion_de_ventas_id"),
    F.col("segmento_credito"),
)

bsid_df = spark.table(bsid_table).filter(
    (F.col("ZTERM") != "CP00") & (F.col("AUGBL") != " ")
)

invoice_df = (
    bsid_df.filter(
        F.col("BLART").isin(
            "DD",
            "DX",
            "ND",
            "RC",
            "RV",
        )
    )
    .groupBy("KUNNR", "KKBER", "XBLNR")
    .agg(F.sum("DMBTR").alias("invoice_amount_val"))
)

payments_df = (
    bsid_df.filter(
        F.col("BLART").isin(
            "AB",
            "AJ",
            "DC",
            "DG",
            "DZ",
            "NA",
            "NC",
            "NF",
            "RI",
        )
    )
    .groupBy("KUNNR", "KKBER", "XBLNR")
    .agg(F.sum("DMBTR").alias("payment_amount_val"))
)

transaction_df = (
    invoice_df.join(payments_df, ["KUNNR", "KKBER", "XBLNR"], "left")
    .select(
        F.col("KUNNR").alias("cliente_id"),
        F.col("KKBER").alias("segmento_credito"),
        F.col("XBLNR").alias("control_id"),
        (
            F.col("invoice_amount_val")
            - F.coalesce(F.col("payment_amount_val"), F.lit(0))
        ).alias("pending_amount"),
    )
    .groupBy("cliente_id", "segmento_credito")
    .agg(F.round(F.sum("pending_amount"), 2).alias("used_credit"))
)

segment_credits_df = control_credito.join(
    transaction_df, ["cliente_id", "segmento_credito"], "left"
).select(
    F.col("cliente_id"),
    F.col("segmento_credito"),
    F.col("credito_limite"),
    F.greatest(F.coalesce(F.col("used_credit"), F.lit(0)), F.lit(0)).alias(
        "credito_usado"
    ),
)

# Se añaden segmento de creditos digitales
digital_credits_df = spark.table(y2326_table).select(
    F.col("KUNNR").alias("cliente_id"),
    F.col("KKBER").alias("segmento_credito"),
    F.col("KLIMK").cast(DecimalType(10, 2)).alias("credito_limite"),
    F.col("SKFOR").cast(DecimalType(10, 2)).alias("credito_usado"),
)

# Se añade lectura a metodo de pago
payment_methods_df = (
    spark.table(knb1_table)
    .filter(F.col("ZWELS").contains("D"))
    .select(
        F.col("KUNNR").alias("cliente_id"),
        F.col("BUKRS").alias("sociedad_de_ventas_id"),
        F.col("ZWELS").alias("payment_method_cd"),
    )
)
# Los creditos digitales deben ser solo los que cumplen ambas condiciones
digital_credits_df = payment_methods_df.join(
    digital_credits_df, ["cliente_id"], "inner"
).select(
    F.col("cliente_id"),
    F.col("segmento_credito"),
    F.col("credito_limite"),
    F.col("credito_usado"),
)

segment_credits_df = segment_credits_df.unionByName(digital_credits_df)
# COMMAND ----------

ECC_LAT_CODE = conf.sap_params.coordinates.ecc.lat_code
ECC_LON_CODE = conf.sap_params.coordinates.ecc.lon_code
HANA_LAT_CODE = conf.sap_params.coordinates.hana.lat_code
HANA_LON_CODE = conf.sap_params.coordinates.hana.lon_code

# TODO: Este código debe ser ajustado y simplificado a la salida de la ola 3
# Ahora es necesario validar fuente porque el cliente puede existir en ambas a la vez
df_base = spark.table(ausp_table).filter(
    F.col("ATINN").isin(ECC_LAT_CODE, ECC_LON_CODE, HANA_LAT_CODE, HANA_LON_CODE)
).select(
    F.substring(F.col("OBJEK").cast("string"), -10, 10).alias("cliente_id"),
    F.col("ATFLV").alias("coordenadas"),
    F.col("ATINN"),
    F.col("fuente_cd")
)

window_spec = Window.partitionBy("cliente_id").orderBy(
    F.when(F.col("fuente_cd") == "sap_s4hana", 1).otherwise(2)
)

# Me interesa solo el registro de HANA si el cliente existe en ambas fuentes
df_with_best_source = df_base.withColumn("best_fuente_cd", F.first("fuente_cd").over(window_spec))
df_prioritized = df_with_best_source.filter(F.col("fuente_cd") == F.col("best_fuente_cd")).drop("best_fuente_cd")

valores_caracteristicas = df_prioritized.withColumn(
    "tipo_coordenada",
    F.when((F.col("fuente_cd") == "sap_ecc") & (F.col("ATINN") == ECC_LAT_CODE), "latitud")
     .when((F.col("fuente_cd") == "sap_ecc") & (F.col("ATINN") == ECC_LON_CODE), "longitud")
     .when((F.col("fuente_cd") == "sap_s4hana") & (F.col("ATINN") == HANA_LAT_CODE), "latitud")
     .when((F.col("fuente_cd") == "sap_s4hana") & (F.col("ATINN") == HANA_LON_CODE), "longitud")
)

coordenadas = valores_caracteristicas.groupBy("cliente_id").agg(
    F.max(F.when(F.col("tipo_coordenada") == "latitud", F.col("coordenadas"))).alias("latitud_val"),
    F.max(F.when(F.col("tipo_coordenada") == "longitud", F.col("coordenadas"))).alias("longitud_val")
)


impuestos_df = (
    spark.table(t005u_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("region_txt"),
        F.col("BLAND").alias("region_cd"),
        F.col("LAND1").alias("pais_cd"),
    )
)

municipio_df = (
    spark.table(t005h_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("CITYC").alias("municipio_cd"),
        F.col("BEZEI").alias("municipio_txt"),
        F.col("LAND1").alias("pais_cd"),
        F.col("REGIO").alias("region_cd"),
    )
)


sector_indutrial_df = (
    spark.table(t016t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BRTXT").alias("industryCode"),
        F.col("BRSCH").alias("ramo_cat"),
    )
)

maestro_deudores_df = (
    spark.table(tbrct_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("VTEXT").alias("industryCode1"),
        F.col("BRACO").alias("BRAN1"),
    )
)

grupo_clientes_2_df = (
    spark.table(tvv2t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("canal_txt"),
        F.col("KVGR2").alias("canal_cd"),
    )
)

grupo_clientes_3_df = (
    spark.table(tvv3t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("subcanal_txt"),
        F.col("KVGR3").alias("subcanal_cd"),
    )
)

grupo_clientes_4_df = (
    spark.table(tvv4t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("mercado_txt"),
        F.col("KVGR4").alias("mercado_cd"),
    )
)

grupo_clientes_5_df = (
    spark.table(tvv5t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("etiqueta_txt"),
        F.col("KVGR5").alias("etiqueta_cd"),
    )
)

unidad_org_oficina_df = (
    spark.table(tvkbt_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BEZEI").alias("oficina_de_ventas_txt"),
        F.col("VKBUR").alias("oficina_de_ventas_id"),
    )
)

deudores_df = (
    spark.table(t171t_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("BZTXT").alias("ruta_txt"),
        F.col("BZIRK").alias("ruta_id"),
        F.substring("ruta_id", -3, 3).cast("integer").alias("ruta_tipo_cd"),
    )
)

clasificacion_estrellas = spark.table(
    f"{BRONZE_CATALOG}.cbc_cliente.clasificacion_estrellas"
).select(
    F.col("clasificacion_abc"),
    F.col("estrellas_cd"),
    F.col("estrellas_txt"),
)

region_oficina_venta_df = spark.table(y0437_table).select(
    F.col("REGIO").alias("region_comercial_id"),
    F.col("VKBUR").alias("oficina_de_ventas_id"),
)

region_comercial_df = spark.table(y0436_table).select(
    F.col("REGIO").alias("region_comercial_id"),
    F.col("REGION_NAME").alias("region_comercial_txt"),
)

canal_distribucion_df = (
    spark.table(tvtwt_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("VTEXT").alias("canal_de_distribucion_txt"),
        F.col("VTWEG").alias("canal_de_distribucion_cd"),
    )
)

org_ventas_df = (
    spark.table(tvkot_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("VKORG").alias("organizacion_de_ventas_id"),
        F.col("VTEXT").alias("organizacion_de_ventas_txt"),
    )
)

ruta_supervisor_df = (
    spark.table(tvgrt_table)
    .filter(F.col("SPRAS") == "S")
    .select(
        F.col("VKGRP").alias("ruta_supervisor_id"),
        F.col("BEZEI").alias("ruta_supervisor_txt"),
    )
)

miembros_lealtad = (
    spark.table(f"{LOYALTY_MEMBERS}")
    .filter((F.col("country") == country_cd) & (F.col("is_actived") == "true"))
    .select(
        F.col("client_id").alias("cliente_id"),
        F.col("is_actived").alias("loyalty"),
    )
)

data_enrollment_df = (
    spark.table(data_enrollment)
    .filter(F.col("active") == "true")
    .select(
        F.col("client_id").alias("cliente_id"),
        F.col("active").alias("isEnrollment"),
        F.col("updated_at"),
        F.col("number_phone").alias("numero_telefonico_pc_txt"),
        F.lit("enrollment").alias("fuente"),
    )
    .distinct()
)

data_enrollment_phone_df = data_enrollment_df.select(
    "cliente_id", "numero_telefonico_pc_txt", "updated_at", "fuente"
)
data_enrollment_df = data_enrollment_df.select("cliente_id", "isEnrollment")

numeros_telefono = (
    spark.table(adr2_table)
    .filter(F.col("R3_USER") == 1)
    .select(
        F.col("ADDRNUMBER").alias("adrnr"),
        F.col("TELNR_LONG"),
        F.col("R3_USER"),
        F.lit("CBC").alias("fuente"),
        F.lit("").alias("updated_at"),
    )
    .groupBy("adrnr")
    .agg(
        F.max("TELNR_LONG").alias("numero_telefonico_pc_txt"),
        F.first("updated_at").alias("updated_at"),
        F.first("fuente").alias("fuente"),
    )
)


contact_phone_df = (
    spark.table(data_integration_contact_phone)
    .select(
        F.col("client_id").alias("cliente_id"),
        F.col("updated_at"),
        F.col("phone_number").alias("numero_telefonico_pc_txt"),
        F.lit("contact-phone").alias("fuente"),
    )
)

country_configuration = (
    spark.read.table(CONF_PAISES)
    .where((F.col("pais") == country_cd) & (F.col("area_venta") == "TRUE"))
    .select(
        F.col("pais").alias("pais_cd"),
        F.col("sociedad").alias("sociedad_de_ventas_id"),
        F.col("organizacion_de_ventas").alias("organizacion_de_ventas_id"),
    )
)
country_configuration = F.broadcast(country_configuration)

# COMMAND ----------
# union de tablas primarias
# Union de maestro de visitas con clientes
maestro_cliente_df = (
    maestro_clientes_general.join(maestro_clientes_visita, "cliente_id", "left").join(
        sociedad_ventas_df, on=["organizacion_de_ventas_id"], how="left"
    )
).dropDuplicates(
    ["cliente_id", "ruta_id", "organizacion_de_ventas_id", "sociedad_de_ventas_id"]
)

# COMMAND ----------

# Ensure no duplicates
maestro_cliente_df_dedup = maestro_cliente_df.dropDuplicates(
    ["cliente_id", "ruta_id", "organizacion_de_ventas_id", "sociedad_de_ventas_id"]
)

# join segmento credito con maestro de visitas
maestro_cliente_df = maestro_cliente_df_dedup.join(
    segment_credits_df, on=["cliente_id"], how="left"
).join(
    segmento_credito, on=["organizacion_de_ventas_id", "segmento_credito"], how="left"
)


# COMMAND ----------

maestro_cliente_df = maestro_cliente_df.dropna(subset=["oficina_de_ventas_id"])
# COMMAND ----------
if country_configuration.isEmpty():
    print("Este país no tiene country configuración o no esta el valor en TRUE")
else:
    print(
        "Se encontro configuración de país con valores en TRUE haciendo transformación"
    )
    maestro_cliente_df = (
        maestro_cliente_df.join(
            country_configuration,
            on=["sociedad_de_ventas_id", "organizacion_de_ventas_id", "pais_cd"],
            how="left",
        )
        .withColumn(
            "bloqueo_central_cd",
            F.when(
                F.col("bloqueo_central_cd") == "",
                F.col("bloqueo_central_alternativo_cd"),
            ).otherwise(F.col("bloqueo_central_cd")),
        )
        .withColumn(
            "peticion_borrado_central_flag",
            F.when(
                F.col("peticion_borrado_central_flag") != "X",
                F.col("peticion_borrado_central_alternativo_flag"),
            ).otherwise(F.col("peticion_borrado_central_flag")),
        )
        .drop(
            "bloqueo_central_alternativo_cd",
            "peticion_borrado_central_alternativo_flag",
        )
    )
## COMMAND ----------

# logica para crear diccionario de telefonos
maestro_telefonos_df = (
    maestro_cliente_df.join(numeros_telefono, on=["adrnr"], how="inner")
    .select(
        "cliente_id",
        "numero_telefonico_pc_txt",
        "fuente",
        F.lit("").alias("updated_at"),
    )
    .distinct()
)

maestro_telefonos_df = maestro_telefonos_df.unionByName(
    data_enrollment_phone_df
).unionByName(contact_phone_df)

# COMMAND ----------

# Tabla de segmentación digital de clientes
segmentacion_digital_clientes_df = spark.table(segmentacion_digital_table).filter((F.col("pais_cd") == country_cd))

# Definir ventana para obtener el registro más reciente por cliente
window_spec = Window.partitionBy("cliente_id").orderBy(F.desc("periodo_mes_dt"))

# Obtener el registro más reciente para cada cliente (eliminar duplicados)
segmentacion_digital_clientes_df = (segmentacion_digital_clientes_df
                     .withColumn("rank", F.row_number().over(window_spec))
                     .filter(F.col("rank") == 1)
                     .drop("rank"))

# Filtrar resultados para El Salvador (opcional)
segmentacion_digital_clientes_df = segmentacion_digital_clientes_df.select(
    F.col("cliente_id"),
    F.col("segmentacion_digital_txt"),
)

# COMMAND ----------
# vamos a validar la tabla de equipo frio ya que no todos los paises tienen equipo frio.
# Intenta leer la tabla actual si es que existe, sino, fuerza el full_run
cooler_struct = StructType([
    StructField("cooler_id", StringType(), True),
    StructField("serie", StringType(), True),
    StructField("model", StringType(), True),
    StructField("status_leido_este_mes_bool", BooleanType(), True),
    StructField("status_leido_ultimos_30_dias_bool", BooleanType(), True),
])

target_schema = StructType([
    StructField("cliente_id", StringType(), True),
    StructField("historico_equipo_frio_dict", ArrayType(cooler_struct), True),
])

empty_cold_machine = target_schema

try:
    # Intenta leer la tabla por si no existe
    df_equipo_frio_validado = DeltaTable.forName(
        spark, equipo_frio_table
    )
    # Usamos el conector delta directamente, para poder hacer merge después
    # Datos de equipo frío
    df_equipo_frio_validado = (
        spark.table(equipo_frio_table).
        select(
            F.col("idCustomer").alias("cliente_id"),
            # Asegura ARRAY<STRUCT> y maneja null -> array() vacío
            F.when(
                F.col("listColdMachine").isNull(),
                F.array().cast(ArrayType(cooler_struct))
            ).otherwise(
                F.col("listColdMachine").cast(ArrayType(cooler_struct))
            ).alias("historico_equipo_frio_dict")
        )
    )

except AnalysisException:
    print(
        f"La tabla {equipo_frio_table} no existe. Se forzará un crear un df vacio"
    )
    # Con esto garantizamos que si se tieen paises que no tienen equipo frio no se reviente la etl
    df_equipo_frio_validado = spark.createDataFrame([], empty_cold_machine)

equipo_frio_df = df_equipo_frio_validado

# COMMAND ----------

# union de tablas secunarias

maestro_cliente_df = (
    maestro_cliente_df.join(coordenadas, on=["cliente_id"], how="left")
    .join(maestro_telefonos_df, on=["cliente_id"], how="left")
    .join(impuestos_df, on=["pais_cd", "region_cd"], how="left")
    .join(municipio_df, on=["pais_cd", "region_cd", "municipio_cd"], how="left")
    .join(org_ventas_df, on=["organizacion_de_ventas_id"], how="left")
    .join(grupo_clientes_2_df, on=["canal_cd"], how="left")
    .join(grupo_clientes_3_df, on=["subcanal_cd"], how="left")
    .join(grupo_clientes_4_df, on=["mercado_cd"], how="left")
    .join(grupo_clientes_5_df, on=["etiqueta_cd"], how="left")
    .join(unidad_org_oficina_df, on=["oficina_de_ventas_id"], how="left")
    .join(deudores_df, on=["ruta_id"], how="left")
    .join(clasificacion_estrellas, on=["clasificacion_abc"], how="left")
    .join(region_oficina_venta_df, on=["oficina_de_ventas_id"], how="left")
    .join(region_comercial_df, on=["region_comercial_id"], how="left")
    .join(canal_distribucion_df, on=["canal_de_distribucion_cd"], how="left")
    .join(ruta_supervisor_df, on=["ruta_supervisor_id"], how="left")
    .join(sector_indutrial_df, on=["ramo_cat"], how="left")
    .join(maestro_deudores_df, on=["BRAN1"], how="left")
    .join(miembros_lealtad, on=["cliente_id"], how="left")
    .join(data_enrollment_df, on=["cliente_id"], how="left")
    .join(segmentacion_digital_clientes_df, on=["cliente_id"], how="left")    
)
# COMMAND ----------


# estructura de paymentMethods y showcredit bloqueo_central_cd y peticion_borrado_central_flag
maestro_cliente_df = (
    maestro_cliente_df.withColumn(
        "amountAvailable",
        F.greatest(
            F.col("credito_limite") - F.col("credito_usado"),
            F.lit(0),
        ),
    )
    .withColumn(
        "showCredit",
        F.when(F.col("credit_days_val") == 0, False).otherwise(True),
    )
    .withColumn(
        "bloqueo_central_cd",
        F.when(
            F.col("bloqueo_central_cd").isNotNull()
            & (F.col("bloqueo_central_cd") != ""),
            True,
        ).otherwise(False),
    )
    .withColumn("frequency", F.when(F.col("KATR8") == "YFC", True).otherwise(False))
    .withColumn(
        "immediateDelivery", F.when(F.col("KATR7") == "YEI", True).otherwise(False)
    )
    .withColumn(
        "peticion_borrado_central_flag",
        F.when(
            F.col("peticion_borrado_central_flag").isNotNull()
            & (F.col("peticion_borrado_central_flag") != ""),
            True,
        ).otherwise(False),
    )
    .withColumn(
        "detalle_creditos_dict",
        F.struct(
            F.col("cliente_id"),
            F.col("segmento_credito").alias("tipo_credito_cd"),
            F.col("credito_limite").cast("double").alias("credito_limite_val"),
            F.col("credito_usado").cast("double").alias("credito_utilizado_val"),
            F.col("amountAvailable").cast("double").alias("credito_disponible_val"),
            F.col("showCredit").alias("credito_activo_flag"),
        ),
    )
    .withColumn(
        "plan_visitas_frecuencia_comercial_cd", F.col("plan_visitas_frecuencia_cd")
    )
    .withColumn(
        "plan_visitas_frecuencia_cd",
        F.when(
            (F.col("frequency") == True)
            & (F.length(F.col("plan_visitas_frecuencia_cd")) == 1),
            F.when(F.col("plan_visitas_frecuencia_cd").isin("L", "J"), "LJ")
            .when(F.col("plan_visitas_frecuencia_cd").isin("M", "V"), "MV")
            .when(F.col("plan_visitas_frecuencia_cd").isin("R", "S"), "RS")
            .otherwise(F.col("plan_visitas_frecuencia_cd")),
        ).otherwise(F.col("plan_visitas_frecuencia_cd")),
    )
)
# estructura de customergroup
maestro_cliente_df = maestro_cliente_df.withColumn(
    "clasificacion_cliente_dict",
    F.struct(
        F.col("group1"),
        F.col("canal_cd").alias("group2"),
        F.col("subcanal_cd").alias("group3"),
        F.col("mercado_cd").alias("group4"),
        F.col("etiqueta_cd").alias("group5"),
    ),
)

# estructura de telefonos
maestro_cliente_df = maestro_cliente_df.withColumn(
    "historico_telefonos_dict",
    F.struct(
        F.col("numero_telefonico_pc_txt").alias("numero_telefono_txt"),
        F.col("updated_at").alias("fecha_actualizacion_dt"),
        F.col("fuente").alias("fuente_cd"),
    ),
)

maestro_cliente_df = maestro_cliente_df.groupBy(
    "pais_cd",
    "cliente_id",
    "documento_fiscal_1_txt",
    "nombre_comercial_txt",
    "nombre_encargado_txt",
    "industria_cat",
    "estrellas_txt",
    "equipo_frio_puertas_qty",
    "direccion_txt",
    "bloqueo_central_cd",
    "peticion_borrado_central_flag",
    "longitud_val",
    "latitud_val",
    "region_cd",
    "region_txt",
    "municipio_txt",
    "sociedad_de_ventas_id",
    "organizacion_de_ventas_id",
    "organizacion_de_ventas_txt",
    "mercado_cd",
    "mercado_txt",
    "canal_cd",
    "canal_txt",
    "subcanal_cd",
    "subcanal_txt",
    "etiqueta_cd",
    "etiqueta_txt",
    "oficina_de_ventas_id",
    "oficina_de_ventas_txt",
    "ruta_id",
    "ruta_txt",
    "ruta_tipo_cd",
    "estrellas_cd",
    "canal_de_distribucion_cd",
    "canal_de_distribucion_txt",
    "sector_cd",
    "region_comercial_id",
    "region_comercial_txt",
    "centro_suministrador_id",
    "ruta_supervisor_id",
    "ruta_supervisor_txt",
    "credit_days_val",
    "plan_visitas_frecuencia_cd",
    "plan_visitas_frecuencia_comercial_cd",
    "fecha_creacion_dt",
    "clasificacion_cliente_dict",
    "customerSchema",
    "fiscalCode2",
    "fiscalCode3",
    "fiscalCode4",
    "fiscalCode5",
    "frequency",
    "immediateDelivery",
    "ramo_cat",
    "industryCode",
    "industryCode1",
    "paymentCondition",
    "priceGroup",
    "priceList",
    "loyalty",
    "isEnrollment",
    "frecuencia_flag",
    "clasificacion_abc_cd",
    "segmentacion_digital_txt",    
).agg(
    F.collect_set("detalle_creditos_dict").alias("detalle_creditos_dict"),
    F.collect_set("historico_telefonos_dict").alias("historico_telefonos_dict"),
)

# COMMAND ----------
# agrego equipo frio por aparte ya que como se comenta
# no todos los paises tienen equipo frio
maestro_cliente_df = (
    maestro_cliente_df
    .join(
        equipo_frio_df,
        how="left",
        on=["cliente_id"],
    )
)

# COMMAND ----------

# ordenamiento de columnas
maestro_cliente_silver_df = maestro_cliente_df.select(
    F.lit("cbc").alias("empresa_id"),
    F.lit("SAP_ECC").alias("fuente_cd"),
    F.col("pais_cd"),
    F.col("cliente_id"),
    F.col("documento_fiscal_1_txt"),
    F.col("nombre_comercial_txt"),
    F.col("nombre_encargado_txt"),
    F.col("industria_cat"),
    F.col("estrellas_txt"),
    F.col("equipo_frio_puertas_qty"),
    F.col("direccion_txt"),
    F.col("bloqueo_central_cd"),
    F.col("peticion_borrado_central_flag"),
    (F.col("bloqueo_central_cd") | F.col("peticion_borrado_central_flag")).alias("bloqueo_cliente_flag"),
    F.col("longitud_val"),
    F.col("latitud_val"),
    F.col("historico_telefonos_dict"),
    F.col("region_cd"),
    F.col("region_txt"),
    F.col("municipio_txt"),
    F.col("sociedad_de_ventas_id"),
    F.col("organizacion_de_ventas_id"),
    F.col("organizacion_de_ventas_txt"),
    F.col("mercado_cd"),
    F.col("mercado_txt"),
    F.col("canal_cd"),
    F.col("canal_txt"),
    F.col("subcanal_cd"),
    F.col("subcanal_txt"),
    F.col("etiqueta_cd"),
    F.col("etiqueta_txt"),
    F.col("oficina_de_ventas_id"),
    F.col("oficina_de_ventas_txt"),
    F.col("ruta_id"),
    F.col("ruta_txt"),
    F.col("ruta_tipo_cd"),
    F.col("estrellas_cd"),
    F.col("canal_de_distribucion_cd"),
    F.col("canal_de_distribucion_txt"),
    F.col("sector_cd"),
    F.col("region_comercial_id"),
    F.col("region_comercial_txt"),
    F.col("centro_suministrador_id"),
    F.col("ruta_supervisor_id"),
    F.col("ruta_supervisor_txt"),
    F.col("credit_days_val"),
    F.col("plan_visitas_frecuencia_cd"),
    F.col("plan_visitas_frecuencia_comercial_cd"),
    F.col("fecha_creacion_dt"),
    F.col("clasificacion_cliente_dict"),
    F.col("customerSchema").alias("esquema_cliente_cd"),
    F.col("fiscalCode2").alias("documento_fiscal_2_txt"),
    F.col("fiscalCode3").alias("documento_fiscal_3_txt"),
    F.col("fiscalCode4").alias("documento_fiscal_4_txt"),
    F.col("fiscalCode5").alias("documento_fiscal_5_txt"),
    F.col("frequency").alias("frecuencia_activa_flag"),
    F.col("frecuencia_flag"),
    F.col("immediateDelivery").alias("entrega_inmediata_flag"),
    F.col("industryCode").alias("ramo_txt"),
    F.col("ramo_cat"),
    F.col("industryCode1").alias("dominio_cadena_txt"),
    F.col("paymentCondition").alias("metodo_pago_cd"),
    F.col("detalle_creditos_dict"),
    F.col("priceGroup").alias("grupo_precios_cd"),
    F.col("priceList").alias("lista_precios_cd"),
    F.col("clasificacion_abc_cd"),
    F.col("segmentacion_digital_txt"),
    F.col("historico_equipo_frio_dict"),
    F.when(F.col("loyalty") == "true", True)
    .otherwise(False)
    .alias("cliente_loyalty_flag"),
    F.when(F.col("isEnrollment") == "true", True)
    .otherwise(False)
    .alias("enrolamiento_flag"),
)


# COMMAND ----------

maestro_cliente_silver_df = maestro_cliente_silver_df.dropDuplicates(
    ["cliente_id", "ruta_id", "organizacion_de_ventas_id", "sociedad_de_ventas_id"]
)

path_core_cliente = resolve_full_table_path(MAESTRO_CLIENTE)
print(f"Writing {MAESTRO_CLIENTE} in {path_core_cliente}")

write_to_datalake(
    maestro_cliente_silver_df,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")
     .option("delta.autoOptimize.optimizeWrite", "true")
     .option("delta.autoOptimize.autoCompact", "true")
     ),
    full_table_name=MAESTRO_CLIENTE,
    full_table_path=path_core_cliente,
    retention_days=7,
)

# Optimizar tabla
spark.sql(f"OPTIMIZE {MAESTRO_CLIENTE}")