# Databricks notebook source

# COMMAND ----------

import os
import pyspark.sql.functions as F
from pycoritas.connectors.mongo_db import write_df_to_mongo_optimized
from src.utils.logging_config import get_logger
from src.project import task_init
from pyspark.sql.window import Window
# COMMAND ----------

# Inicialización
spark, dbutils, conf, docs = task_init()
logger = get_logger(__name__)

# COMMAND ----------

try:
    tickets_table = conf.api_sigo.endpoints.tickets.target_table
    corporate_accounts_table = conf.api_sigo.endpoints.corporate_accounts.target_table
    comments_table = conf.api_sigo.endpoints.ticket_comments.target_table
    request_party_users_table = conf.api_sigo.endpoints.request_party_users.target_table
    mongo_db_name = conf.mongo_care.db
    mongo_collection_name = conf.mongo_care.customer_tickets
    mongo_uri = os.environ["MONGO_AD_URI"]

    tickets_df = spark.read.table(tickets_table)
    
    # este proceso es un proceso de limpieza para algunos client id de la colecction tickets
    # algunos id vienen en un formato incorrecto es por esto que vamos a flitrarlos
    tickets_with_wrong_client_id = tickets_df.filter(
        (F.col("cliente_id").startswith("100")) &
        (F.length(F.col("cliente_id")) > 7)
    )

    # Obtener tickets que ya están correctos (no necesitan limpieza)
    tickets_already_correct = tickets_df.filter(
        ~((F.col("cliente_id").startswith("100")) &
          (F.length(F.col("cliente_id")) > 7))
    )

    # obtener las columnas que necesitamos de corporate accounts
    corporate_accounts_df = spark.read.table(corporate_accounts_table).select(
        F.col("cuenta_id"),
        F.col("external_id"),
    )
    # para limpiarlos nececitamos la coleccion corporate accounts donde se encuentran algunos id correctos en el campo externalId
    # sin embargo la relacion no es 1-1 por lo cual nos quedaremos con el primer registro que encontremos corporate accounts
    window_spec = Window.partitionBy("cuenta_id").orderBy("cuenta_id")

    # filtramos y deduplcamos registros de corporate accounts
    corporate_accounts_dedup = corporate_accounts_df.filter(
        (F.col("external_id").isNotNull()) &
        (F.col("external_id") != "")
    ).withColumn("row_num", F.row_number().over(window_spec)).filter(
        F.col("row_num") == 1
    ).drop("row_num")

    # realizamos un join
    clean_client_id = tickets_with_wrong_client_id.join(
        corporate_accounts_dedup,
        on=tickets_with_wrong_client_id["cliente_id"] == corporate_accounts_dedup["cuenta_id"],
        how="left"
    )

    # obtenemos un df con algunos cliente_id limpios
    corrected_tickets = clean_client_id.select(
        *[col for col in tickets_with_wrong_client_id.columns if col != "cliente_id"],
        F.when(
            (F.col("external_id").isNotNull()) &
            (F.col("external_id") != ""),
            F.col("external_id")
        ).otherwise(
            tickets_with_wrong_client_id["cliente_id"]
        ).alias("cliente_id")
    )

    # es probable que frente a la cantidad de datos seam pocos ya que muchos id externo vienen vacios
    successful_replacements_count = corrected_tickets.filter(
        ~(F.col("cliente_id").startswith("100")
          & (F.length(F.col("cliente_id")) > 7))
    ).count()

    print(f"se han limpiado {successful_replacements_count} cliente_id")

    # asegurarse que despues de la limpieza ambos df tengan las mismas columnas
    column_order = tickets_df.columns
    tickets_already_correct = tickets_already_correct.select(*column_order)
    corrected_tickets = corrected_tickets.select(*column_order)

    df_tickets_cleaned = tickets_already_correct.union(corrected_tickets)

    logger.info(
        f"Leyendo y seleccionando columnas de la tabla de tickets: {tickets_table}")

    df_tickets = df_tickets_cleaned.select(
        F.col("object_id"),
        F.col("ticket_id"),
        F.col("producto_id").alias("product_id"),
        F.col("producto_descripcion_txt").alias("product_description"),
        F.col("cliente_id").alias("client_id"),
        F.col("serie_id").alias("serial_number"),
        F.col("autor_ticket").alias("created_by"),
        F.col("nombre_contacto_principal").alias("main_contact_name"),
        F.col("nombre_partido_destinatario_txt").alias("recipient_name"),
        F.col("asunto_ticket").alias("ticket_subject"),
        F.col("origen_caso_txt").alias("case_origin_text"),
        F.col("estado_ticket_cd").alias("ticket_status_code"),
        F.col("estado_ticket_txt").alias("ticket_status_text"),
        F.col("problema_servicio_txt").alias("service_issue_text"),
        F.col("prioridad_servicio_txt").alias("ticket_priority_text"),
        F.col("categoria_causa_txt").alias("cause_category_text"),
        F.col("categoria_objeto_txt").alias("object_category_text"),
        F.col("categoria_incidente_txt").alias("incident_category_text"),
        F.col("fecha_recepcion_inicial").alias("initial_receipt_date"),
        F.col("fecha_creacion").alias("creation_date"),
        F.col("fecha_modificacion").alias("modification_date"),
        F.col("fecha_finalizacion_solicitud").alias("request_completion_date"),
        F.col("fecha_cierre_solicitud").alias("request_close_date"),
        F.col("ruta_venta_kut").alias("sales_route_kut"),
        F.col("fecha_cierre_kut").alias("closing_date_kut"),
        F.col("fecha_ejecucion_kut").alias("execution_date_kut"),
        F.col("fecha_hora_ultima_modificacion").alias("last_modification_date")
    )

    logger.info(f"Leyendo y seleccionando columnas de la tabla de comentarios: {comments_table}")
    df_comments = spark.read.table(comments_table).select(
        F.col("ticket_object_id"),
        F.col("comentario_txt").alias("comment_text"),
        F.col("fecha_creacion_comentario").alias("comment_creation_date"),
        F.col("creado_por_usuario").alias("created_by_user")
    )

    logger.info(f"leyendo y seleccionando columnas de la tabla request party users: {request_party_users_table} ")
    df_request_party_users = spark.read.table(request_party_users_table).select(
        F.col("ticket_object_id"),
        F.col("rol_participante_cd").alias("role_code"),
        F.col("telefono").alias("phone_number"),
        F.col("etag")
    ).where(F.col("rol_participante_cd") == "214")


    logger.info("Uniendo los DataFrames de tickets y comentarios")
    df_joined = df_tickets.join(
        df_comments,
        df_tickets.object_id == df_comments.ticket_object_id,
        "inner"
    )

    logger.info("Uniendo el dataframe tickets y comentarios con party users ")
    df_joined = df_joined.join(
        df_request_party_users,
        df_joined.ticket_object_id == df_request_party_users.ticket_object_id,
        "left"
    )

    # Agrupar para crear el documento final ---
    logger.info("Agrupando comentarios para generar un único documento por ticket.")
    df_final_to_mongo = df_joined.groupBy(
        "ticket_id", "product_id", "product_description", "client_id", "serial_number", "created_by",
        "main_contact_name", "recipient_name", "ticket_subject", "case_origin_text",
        "ticket_status_code", "ticket_status_text", "service_issue_text", 
        "ticket_priority_text", "cause_category_text", "object_category_text",
        "incident_category_text", "initial_receipt_date", "creation_date", 
        "modification_date", "request_completion_date", "request_close_date",
        "sales_route_kut", "closing_date_kut", "execution_date_kut", 
        "last_modification_date"
    ).agg(
        F.collect_list(
            F.struct(
                F.col("comment_text"),
                F.col("comment_creation_date"),
                F.col("created_by_user")  # Avoid column name conflicts
            )
        ).alias("comments"),
        F.collect_set(
            F.struct(
                F.col("phone_number")
            ) 
        ).alias("client_phones")
    )

    logger.info("Iniciando escritura en MongoDB.")
    write_df_to_mongo_optimized(
        df=df_final_to_mongo.repartition(1024, "ticket_id"),
        mode="append",
        db=mongo_db_name,
        collection=mongo_collection_name,
        mongo_uri=mongo_uri,
        new_ids="ticket_id",
        drop_index=False,
        max_batch_size="5120",
    )

    logger.info("Escritura en MongoDB completada exitosamente.")

except Exception as e:
    logger.error("Ha ocurrido un error crítico en el proceso de Silver a Mongo.", exc_info=True)
    raise e