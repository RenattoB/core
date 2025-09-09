# Databricks notebook source
# MAGIC %sh

# COMMAND ----------
from datetime import timedelta
import pyspark.sql.functions as F

from src.project import task_init
from pycoritas.utils.tz import get_current_date
from pycoritas.orchestration.databricks import resolve_full_table_path

# COMMAND ----------

spark, _, conf, docs = task_init()

SILVER_TABLE_MASTER_INVOICES = conf.silver.tables.maestro_facturacion_latest
INVOICES_MONGO = conf.silver.tables.invoices_mongo
INVOICES = conf.silver.tables.invoices

cd_country = conf.country_cd.upper()
current_date = get_current_date()

max_date = current_date - timedelta(days=1)
max_date_str = max_date.strftime("%Y-%m-%d")

min_date_str = (
    (current_date - timedelta(days=7)).strftime("%Y-%m-%d")
    if conf.invoice_min_date_str == ""
    else conf.invoice_min_date_str
)

execution_date = current_date.date()

# COMMAND ----------
print(f"Extracting data from: {min_date_str}-{max_date_str}")

invoice_master_df = (
    spark.table(SILVER_TABLE_MASTER_INVOICES)
    .select(
        F.col("pais_cd").alias("country"),
        F.col("sociedad_de_ventas_id"),
        F.col("cliente_id").alias("client_id"),
        F.col("factura_id").alias("invoice"),
        F.col("material_id").alias("material"),
        F.col("ruta_id").alias("route_id"),
        F.col("fecha_factura_dt"),
        F.col("fecha_creacion_factura_dt"),
    )
    .where(
        (F.col("fecha_creacion_factura_dt") >= min_date_str)
        & (F.col("pais_cd") == cd_country)
    )
)

drop_columns = ["item", "refused_items", "updated_at", "items"]
# COMMAND ----------
df_pre_order_exploded = (
    (spark.table(INVOICES_MONGO)).where(F.col("country") == cd_country).cache()
)

df_pre_order_exploded = (
    df_pre_order_exploded.withColumn("item", F.explode(F.col("items")))
    .select(
        "*",
        F.col("item.discount").alias("discount"),
        F.col("item.material").alias("material"),
        F.col("item.material_name").alias("material_name"),
        F.col("item.price").alias("price"),
        F.col("item.quantity").alias("quantity"),
        F.col("item.sales_unit").alias("sales_unit"),
        F.col("item.suggestedOrder").alias("suggestedOrder"),
        F.col("item.suggestedOrderOrigen").alias("suggestedOrderOrigen"),
        F.col("item.supply_center").alias("supply_center"),
        F.col("item.tax").alias("tax"),
    )
    .orderBy(F.col("invoice").desc())
    .drop(*drop_columns)
)

key_columns_invoice = [
    "country",
    "invoice",
    "client_id",
    "material",
    "route_id",
]

df_refused_items = df_pre_order_exploded.join(
    F.broadcast(invoice_master_df), on=key_columns_invoice, how="left_anti"
)

preorders_df = df_pre_order_exploded.join(
    df_refused_items, on=key_columns_invoice, how="left_anti"
)

key_columns_history = [
    "_id",
    "client_id",
    "country",
    "invoice",
    "message_unique_id",
    "sales_document",
]

columns_materials = [
    "discount",
    "material",
    "material_name",
    "price",
    "quantity",
    "sales_unit",
    "suggestedOrder",
    "suggestedOrderOrigen",
    "supply_center",
    "tax",
]

column_set = list(df_pre_order_exploded.columns)
column_group = list(set(column_set) - set(columns_materials))

refused_items_agg = (
    df_refused_items.groupBy(*key_columns_history)
    .agg(
        F.collect_list(
            F.struct(
                *columns_materials,
            )
        ).alias("refused_items")
    )
    .drop("items")
)

preorders_df = preorders_df.groupBy(*column_group).agg(
    F.collect_list(
        F.struct(
            *columns_materials,
        )
    ).alias("items")
)

preorders_df = preorders_df.join(refused_items_agg, on=key_columns_history, how="left")

preorders_df = preorders_df.select(
    "*",
    F.lit(current_date).alias("updated_at"),
    F.lit(max_date_str).alias("invoice_date"),
    F.lit(execution_date).alias("execution_date"),
)

full_table_name = INVOICES
full_table_path = resolve_full_table_path(full_table_name)

print(f"Persisting {full_table_name} on \n{full_table_path}.")

(
    preorders_df.write.mode("overwrite")
    .option("path", full_table_path)
    .option("overwritSchema", "true")
    .saveAsTable(full_table_name)
)
