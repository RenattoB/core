from pyspark.sql import functions as F
from pyspark.sql import types as T


def cast_order_schema(df):
    items_schema = T.ArrayType(
        T.StructType(
            [
                T.StructField("discount", T.IntegerType(), True),
                T.StructField("material", T.StringType(), True),
                T.StructField("materialName", T.StringType(), True),
                T.StructField("price", T.DoubleType(), True),
                T.StructField("quantity", T.IntegerType(), True),
                T.StructField("salesUnit", T.StringType(), True),
                T.StructField("suggestedOrder", T.BooleanType(), True),
                T.StructField("suggestedOrderOrigen", T.StringType(), True),
                T.StructField("supplyCenter", T.StringType(), True),
                T.StructField("tax", T.DoubleType(), True),
            ]
        )
    )

    bonis_schema = T.ArrayType(
        T.StructType(
            [
                T.StructField("discount", T.IntegerType(), True),
                T.StructField("material", T.StringType(), True),
                T.StructField("materialName", T.StringType(), True),
                T.StructField("price", T.DoubleType(), True),
                T.StructField("quantity", T.IntegerType(), True),
                T.StructField("salesUnit", T.StringType(), True),
                T.StructField("tax", T.DoubleType(), True),
            ]
        )
    )

    df = df.select(
        F.col("_id").alias("id"),
        F.col("sales_document").alias("salesDocument"),
        F.col("invoice").alias("invoice"),
        F.col("client_id").alias("clientId"),
        F.col("route_id").alias("routeId"),
        F.col("purchase_date").alias("purchaseDate"),
        F.col("delivery_date").alias("deliveryDate"),
        F.col("country").alias("country"),
        F.col("currency").alias("currency"),
        F.col("channel").alias("channel"),
        F.col("doc_type").alias("docType"),
        F.col("sales_org").alias("salesOrg"),
        F.col("sales_office").alias("salesOffice"),
        F.col("payment_condition").alias("paymentCondition"),
        # F.col("payment_method") # This column is dropped every time
        F.col("transaction_id").alias("transactionId"),
        # every item updated fills the conditions that force us to update the
        # order status to ENTREGADO
        F.lit("ENTREGADO").alias("statusOrder"),
        F.col("rejected_reason").alias("rejectedReason"),
        F.col("phone_number").alias("phoneNumber"),
        F.col("status_date").alias("statusDate"),
        F.col("created_at").alias("creationDate"),
        F.col("updated_at").alias("updatedDate"),
        F.col("total_price").alias("totalPrice"),
        F.col("total_tax").alias("totalTax"),
        F.col("total_discount").alias("totalDiscount"),
        F.col("message_unique_id").alias("messageUniqueID"),
        # The following cols get filled with an emtpy array if null
        F.coalesce(F.col("conditionsIn"), F.array()).alias("conditionsIn"),
        F.coalesce(F.col("items").cast(items_schema), F.array()).alias("items"),
        F.coalesce(F.col("bonification").cast(bonis_schema), F.array()).alias(
            "bonification"
        ),
        F.coalesce(F.col("refused_items").cast(items_schema), F.array()).alias(
            "refusedItems"
        ),
    )

    return df.select(
        F.to_json(
            F.struct("*").alias("pre_order_enrich"),
            options={"ignoreNullFields": "false"},
        ).alias("pre_order_enrich_json"),
        F.lit("CRON-HISTORY").alias("key"),
    )
