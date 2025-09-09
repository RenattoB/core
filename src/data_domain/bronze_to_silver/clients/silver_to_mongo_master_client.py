# Databricks notebook source
# COMMAND ----------

import os
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pycoritas.connectors.mongo_db import (
    write_df_to_mongo_optimized,
    read_df_from_mongo,
)

# from src.utils.cdc import purge_collection
from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()
MAESTRO_CLIENTE = conf.silver.tables.maestro_clientes

country_cd = conf.country_cd.upper()

maestro_cliente_mongo = (
    spark.read.table(MAESTRO_CLIENTE)
         .filter(F.col("plan_visitas_frecuencia_cd").isNotNull())
)

# COMMAND ----------

# agregar telefono de CBC para mostrar en colección
maestro_cliente_phones = (
    maestro_cliente_mongo
    .withColumn("telefono", F.explode("historico_telefonos_dict"))
    .select(
        "cliente_id",
        F.col("telefono.numero_telefono_txt"),
        F.col("telefono.fuente_cd"),
        F.col("telefono.fecha_actualizacion_dt")
    )
    # Ordenamos primero por fuente (CBC primero), luego por fecha para enrollment
    .withColumn("prioridad", F.when(F.col("fuente_cd") == "CBC", 0).otherwise(1))
    .orderBy("cliente_id", "prioridad", F.desc("fecha_actualizacion_dt"))
    # Tomamos el primer registro por cliente
    .groupBy("cliente_id")
    .agg(F.first("numero_telefono_txt").alias("numero_telefono_txt"))
)

# agregar nombre de oficinas de venta 

maestro_cliente_mongo = maestro_cliente_mongo.join(
    maestro_cliente_phones,
    on="cliente_id", 
    how="left"
)

# COMMAND ----------

maestro_cliente_mongo = maestro_cliente_mongo.select(
    F.col("numero_telefono_txt").alias("cellPhone"),
    F.current_date().alias("updateDate"),
    F.col("direccion_txt").alias("address"),
    F.col("bloqueo_cliente_flag").alias("blocked"),
    F.col("cliente_id").alias("clientId"),
    F.col("pais_cd").alias("country"),
    F.upper(F.col("region_txt")).alias("department"),
    F.upper(F.col("municipio_txt")).alias("municipality"),
    F.col("fecha_creacion_dt").alias("createdDate"),
    F.col("clasificacion_cliente_dict").alias("customerGroup"),
    F.col("esquema_cliente_cd").cast(T.IntegerType()).alias("customerSchema"),
    F.col("canal_de_distribucion_cd").alias("distrChan"),
    F.col("sector_cd").alias("division"),
    F.col("documento_fiscal_1_txt").alias("fiscalCode1"),
    F.col("documento_fiscal_2_txt").alias("fiscalCode2"),
    F.col("documento_fiscal_3_txt").alias("fiscalCode3"),
    F.col("frecuencia_activa_flag").alias("frequency"),
    F.col("plan_visitas_frecuencia_cd").alias("frequencyDays"),
    F.lit("").alias("idPortfolio"),
    F.col("entrega_inmediata_flag").alias("immediateDelivery"),
    F.col("ramo_txt").alias("industryCode"),
    F.col("dominio_cadena_txt").alias("industryCode1"),
    F.col("enrolamiento_flag").alias("isEnrollment"),
    F.col("nombre_comercial_txt").alias("name"),
    F.col("nombre_encargado_txt").alias("name2"),
    F.col("oficina_de_ventas_id").alias("office"),
    F.col("oficina_de_ventas_txt").alias("officeName"),
    F.col("metodo_pago_cd").alias("paymentCondition"),
    F.transform(
        "detalle_creditos_dict",
        lambda x: F.struct(
            x["tipo_credito_cd"].alias("typeCredit"),
            x["credito_limite_val"].alias("creditLimit"),
            x["credito_utilizado_val"].alias("creditUsed"),
            x["credito_disponible_val"].alias("amountAvailable"),
            x["credito_activo_flag"].alias("showCredit"),
            x["cliente_id"].alias("clientId")            
        )
    ).alias("paymentMethods"),
    F.transform(
        "historico_equipo_frio_dict",
        lambda x: F.struct(
            x["cooler_id"].alias("coolerId"),
            x["serie"],
            x["model"],
            x["status_leido_este_mes_bool"].alias("readLastDays"),
            x["status_leido_ultimos_30_dias_bool"].alias("readLastThirtyDays"),
        )
    ).alias("coolerMachine"),
    F.col("grupo_precios_cd").alias("priceGroup"),
    F.col("lista_precios_cd").alias("priceList"),
    F.col("ruta_id").alias("routeId"),
    F.col("organizacion_de_ventas_id").alias("salesOrg"),
    F.col("centro_suministrador_id").alias("supplyCenter"),
    F.col("estrellas_cd").alias("stars"),
    F.col("ruta_supervisor_id").alias("vendorGroup"),
    F.col("cliente_loyalty_flag").alias("loyalty"),
    F.col("segmentacion_digital_txt").alias("digitalSegmentation"),
    F.col("bloqueo_central_cd").alias("centralBlockingCd")
)


# COMMAND ----------

maestro_cliente_mongo = maestro_cliente_mongo.dropDuplicates(["clientId"])

if not maestro_cliente_mongo.isEmpty():
    # old_master = read_df_from_mongo(
    #     conf.mongo_dm.db,
    #     conf.mongo_dm.maestro_clientes,
    #     os.environ["MONGO_AD_URI"],
    # )

    write_df_to_mongo_optimized(
        maestro_cliente_mongo.repartition(1024, "clientId"),
        "append",
        conf.mongo_dm.db,
        conf.mongo_dm.maestro_clientes,
        os.environ["MONGO_AD_URI"],
        "clientId",
        drop_index=False,
        max_batch_size="5120",
    )

    # if not old_master.isEmpty():
    #     old_master = old_master.where(F.col("country") == country_cd)
    #     purge_collection(
    #         old_master,
    #         maestro_cliente_mongo,
    #         ["clientId"],
    #         conf.mongo_dm.db,
    #         conf.mongo_dm.maestro_clientes,
    #         os.environ["MONGO_AD_URI"],
    #     )

else:
    print("----------------------------------------------------------------")
    print(f"There is no new data for {country_cd}")
    print("----------------------------------------------------------------")
