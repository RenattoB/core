import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

keys = ["sku", "country", "client_id", "external_id"]


def portfolio_structure(df):
    """
    Helper to construct the required portfolio structure. This structure
    both used to construct the base b2b portfolio and the suggested order
    one.
    """
    return (
        df.select(
            F.col("client_id"),
            F.col("external_id"),
            F.col("country"),
            F.struct(
                F.col("sku"),
                F.col("title"),
                F.col("material_group"),
                F.col("source_cd"),
                F.col("min_order_units"),
                F.struct(
                    F.col("full_price"),
                    F.col("taxes"),
                ).alias("price"),
                F.col("units_per_box"),
                F.col("sku_accumulate"),
                F.col("material_redimible_flag").alias("sku_redeem"),
                F.col("material_redimible_qty").alias("quantity_max_redeem"),
                F.col("unidad_de_medida_cd").alias("redeem_unit"),
                F.col("bonus_flag").alias("bonus"),
                F.col("discount_flag").alias("discount"),
                F.col("credit_segment"),
                F.col("combo_flag").alias("combo"),
                F.struct(F.col("type"), F.col("units"), F.col("priority")).alias(
                    "recommendation"
                ),
                F.col("combo_detail").alias("comboDetail"),
            ).alias("variants"),
            F.col("bonus"),
            F.col("discounts"),
        )
        .groupBy("client_id", "external_id", "country")
        .agg(
            F.array_sort(F.collect_set(F.col("variants"))).alias("variants"),
            F.array_sort(
                F.collect_set(F.when(F.col("bonus").isNotNull(), F.col("bonus")))
            ).alias("bonus"),
            F.array_sort(
                F.collect_set(
                    F.when(F.col("discounts").isNotNull(), F.col("discounts"))
                )
            ).alias("discounts"),
        )
    )


def clean_main_routes(
    base_portfolio_df: DataFrame, main_routes_df: DataFrame
) -> DataFrame:
    window_spec = Window.partitionBy("client_id", "organizacion_de_ventas")

    return (
        base_portfolio_df.join(
            main_routes_df,
            on=["client_id", "organizacion_de_ventas", "external_id"],
            how="left",
        )
        .withColumn(
            "match_flag",
            F.max(F.col("fecha_ejecucion").isNotNull()).over(window_spec),
        )
        .withColumn(
            "external_id_last_3_digits",
            F.col("external_id").substr(-3, 3).cast("int")
        )
        .withColumn(
            "row_number",
            F.row_number().over(window_spec.orderBy("external_id_last_3_digits"))
        )
        .filter(
            (~F.col("match_flag") & (F.col("row_number") == 1))
            | (F.col("match_flag") 
            & F.col("fecha_ejecucion").isNotNull())
        )
        .drop("match_flag", "fecha_ejecucion", "external_id_last_3_digits", "row_number")
    )


def clean_general_prices(prices_df: DataFrame, base_taxes_df: DataFrame) -> DataFrame:

    prices_w_taxes_clean_df = (
        prices_df.join(base_taxes_df, keys, "left")
        .groupBy(*keys)
        .agg(
            F.array_sort(
                F.collect_set(
                    F.struct(
                        F.col("impuesto_id").alias("tax_id"),
                        F.when(
                            F.col("tipo_impuesto") == "porcentaje",
                            (F.col("impuesto_val") * 1000).cast("integer"),
                        )
                        .otherwise((F.col("impuesto_val") / 10).cast("integer"))
                        .alias("rate"),
                        F.col("tipo_impuesto").alias("tax_type"),
                    )
                )
            ).alias("taxes"),
            F.first(
                F.when(
                    F.lower(F.col("country")) != "sv",
                    (F.col("price") / 10).cast("integer"),
                ).otherwise(F.col("price"))
            ).alias("full_price"),
        )
        .dropDuplicates()
    )

    return prices_w_taxes_clean_df


def generate_bonus_group(portfolio_bonus_df: DataFrame) -> DataFrame:
    window_spec = Window.partitionBy("external_id", "client_id", "sku_group", "country")

    sku_sale_bonus = portfolio_bonus_df.groupBy(
        F.col("country"),
        F.col("external_id"),
        F.col("client_id"),
        F.col("sku_group"),
    ).agg(F.array_sort(F.collect_set(F.col("sku"))).alias("sku_sale"))

    bonus_group_df = portfolio_bonus_df.select(
        *keys,
        F.col("sku_group"),
        F.col("sku_group").isNotNull().alias("bonus_flag"),
        F.col("start_date"),
        F.col("end_date"),
        F.array_sort(
            F.collect_set(
                F.struct(
                    F.col("minimum"),
                    F.col("maximum"),
                    F.col("split"),
                    F.col("sku_bono").alias("sku"),
                    F.col("bonus_title").alias("title"),
                    F.col("unit_measure"),
                    F.col("bonus"),
                    F.col("bonus_unit_measure"),
                )
            ).over(window_spec)
        ).alias("ranges"),
    ).dropDuplicates()

    bonus_group_df = bonus_group_df.join(
        sku_sale_bonus, ["country", "external_id", "client_id", "sku_group"], "left"
    ).select(
        *keys,
        F.col("bonus_flag"),
        F.when(
            F.col("bonus_flag"),
            F.struct(
                F.col("start_date"),
                F.col("end_date"),
                F.col("sku_group"),
                F.col("ranges"),
                F.col("sku_sale"),
            ),
        )
        .otherwise(F.lit(None))
        .alias("bonus"),
    )

    return bonus_group_df


def generate_discount_group(portfolio_discount_df: DataFrame) -> DataFrame:
    sku_sale_discount = portfolio_discount_df.groupBy(
        F.col("country"),
        F.col("external_id"),
        F.col("client_id"),
        F.col("discount_group"),
        F.col("start_date"),
        F.col("end_date"),
    ).agg(F.array_sort(F.collect_set(F.col("sku"))).alias("sku_sale"))

    discount_group_df = (
        portfolio_discount_df.withColumn(
            "to_include",
            F.when(
                F.max(F.col("motivo") == "YAL").over(Window.partitionBy(*keys)),
                F.col("motivo") == "YAL",
            ).otherwise(True),
        )
        .filter("to_include")
        .groupBy(
            *keys,
            F.col("discount_group"),
        )
        .agg(
            F.array_sort(
                F.collect_set(
                    F.struct(
                        F.col("minimum"),
                        F.col("maximum"),
                        F.col("unit_measure"),
                        F.col("percentage"),
                    )
                )
            ).alias("ranges")
        )
    )

    discount_group_df = discount_group_df.join(
        sku_sale_discount,
        ["country", "external_id", "client_id", "discount_group"],
        "left",
    ).select(
        *keys,
        F.lit(F.col("discount_group").isNotNull()).alias("discount_flag"),
        F.when(F.col("discount_group").isNull(), F.lit(None))
        .otherwise(
            F.struct(
                F.col("start_date"),
                F.col("end_date"),
                F.col("discount_group"),
                F.col("ranges"),
                F.col("sku_sale"),
            )
        )
        .alias("discounts"),
    )

    return discount_group_df


def generate_loyalty_df(
    df_portfolio: DataFrame,
    loyalty_members: DataFrame,
    y2340_df: DataFrame,
) -> DataFrame:

    loyalty_members = loyalty_members.select(
        "client_id",
        "multiplier",
        "is_actived",
        "end_date_multiplier",
    ).filter(F.col("is_actived"))

    points_sku = y2340_df.select(
        F.col("VKBUR").alias("oficina_de_ventas_id"),
        F.trim(F.col("MATNR")).alias("sku"),
        F.when(F.upper(F.col("CANJE")) == "X", True)
        .otherwise(False)
        .alias("material_redimible_flag"),
        F.col("CANTIDAD").cast("integer").alias("material_redimible_qty"),
        F.col("MEINH").alias("unidad_de_medida_cd"),
        F.col("REASON").alias("material_razon_redension_val"),
    ).filter(F.col("unidad_de_medida_cd") == "UN")

    # Select only the require fields and add logic to calculate acumulate flag
    df_portfolio_loyalty_final = (
        df_portfolio.join(points_sku, on=["sku", "oficina_de_ventas_id"], how="left")
        .join(loyalty_members, on="client_id", how="left")
        .withColumn("sku_accumulate", F.col("is_actived"))
    )

    return df_portfolio_loyalty_final


def generate_combo_df(combo_df: DataFrame) -> DataFrame:
    return combo_df.groupBy(
        F.col("country"),
        F.col("external_id"),
        F.col("client_id"),
        F.col("sku"),
    ).agg(
        F.array_sort(
            F.collect_set(
                F.struct(
                    F.col("sku_component_id").alias("sku"),
                    F.col("title_component").alias("title"),
                    F.col("component_quantity_val").cast("integer").alias("quantity"),
                )
            )
        ).alias("combo_detail")
    )
