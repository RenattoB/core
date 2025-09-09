import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from src.utils.pyspark import select_distinct
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.pyspark import latest_by_version
from pycolines.core.databricks.utils import get_spark
from pycolines.core.utils.catalogs import get_current_conf

main_columns_to_group = [
    "cliente_id",
    "material_id",
    "ruta_id",
    "pais_cd",
]

y2400_extra_columns = ["grupo_articulo_cd", "grupo_material_cd"]

y2400_extra_columns_taxes = [
    "grupo_articulo_cd",
    "grupo_material_cd",
    "unidades_caja",
    "price_base_unit_cd",
]

y2400_base_columns = [
    "impuesto_cd",
    "fuente_cd",
    "price_base_unit_cd",
    "precio_base_val",
]

taxes_spine = [
    "material_id",
    "pais_cd",
    "organizacion_de_ventas_id",
    "cliente_id",
    "ruta_id",
]

impuestos_flags = [
    "impuesto_1_bool",
    "impuesto_2_bool",
    "impuesto_3_bool",
    "impuesto_4_bool",
]


def generate_ec_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    # Using this aproach of window functions to make the calculations in the same df
    # instead of filtering the dataframe per tax improve the executiong significantly
    windowSpec = Window.partitionBy(main_columns_to_group)

    CONDITION_ZIVE = (F.col("impuesto_id") == "ZIVE") & (F.col("price_id") == "ZPCE")
    CONDITION_ZIRE = (F.col("impuesto_id") == "ZIRE") & (F.col("price_id") == "ZIRE")
    CONDITION_ZIC1 = (F.col("impuesto_id") == "ZIC1") & (F.col("price_id") == "ZPV1")
    CONDITION_ZICE = (F.col("impuesto_id") == "ZICE") & (F.col("price_id") == "ZPVP")

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_ZIVE | CONDITION_ZIRE | CONDITION_ZIC1 | CONDITION_ZICE
    )

    df_client_prices_taxes_general = (
        (
            # Calculate first the intermediate columns for each tax
            df_client_prices_taxes_filtered.withColumn(
                "rate_zive",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZIVE,
                            F.col("impuesto_val"),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_zire",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZIRE,
                            F.round(
                                (F.col("price_val") * F.col("impuesto_val") / 10000),
                                2,
                            ),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_zic1",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZIC1,
                            (F.col("price_val") * F.col("impuesto_val")),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_zice",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZICE,
                            (
                                F.round(
                                    F.round(
                                        (
                                            (
                                                (
                                                    F.col("price_val")
                                                    / (F.col("rate_zive") + 1)
                                                )
                                                - F.col("rate_zire") * 10000
                                            )
                                            * 100
                                            / 110
                                        )
                                        / 100000,
                                        3,
                                    ),
                                    2,
                                )
                            ),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
        )
        .select(
            "pais_cd",
            "ruta_id",
            "cliente_id",
            "material_id",
            F.when(
                CONDITION_ZIVE,
                F.lit("ZIVE"),
            )
            .otherwise(
                F.when(
                    CONDITION_ZIRE,
                    F.lit("ZIRE"),
                ).otherwise(
                    F.when(
                        CONDITION_ZIC1,
                        F.lit("ZIC1"),
                    ).otherwise(F.when(CONDITION_ZICE, F.lit("ZICE")))
                )
            )
            .alias("taxId"),
            # Depending on the condition, that row should have the tax calculated previously
            (
                F.when(
                    CONDITION_ZIVE,
                    F.col("rate_zive"),
                ).otherwise(
                    F.when(
                        CONDITION_ZIRE,
                        F.col("rate_zire"),
                    ).otherwise(
                        F.when(
                            CONDITION_ZIC1,
                            F.col("rate_zic1"),
                        ).otherwise(F.when(CONDITION_ZICE, F.col("rate_zice")))
                    )
                )
                * 1000
            )
            .cast("integer")
            .alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(F.col("price_id") == "ZPCE")
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            (F.col("price_val") / 10).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_ec_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    df_final_ec_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_ec_taxes, main_columns_to_group, "left")

    return df_final_ec_taxes


def generate_pe_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    windowSpec = Window.partitionBy(main_columns_to_group)
    CONDITION_ZPE3 = F.col("impuesto_id") == "ZPE3"
    CONDITION_ZPE4 = F.col("impuesto_id") == "ZPE4"
    CONDITION_ZPE5 = F.col("impuesto_id") == "ZPE5"
    CONDITION_ZPE1 = F.col("price_id") == "ZPE1"

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_ZPE3 | CONDITION_ZPE4 | CONDITION_ZPE5 | CONDITION_ZPE1
    )

    df_client_prices_taxes_general = (
        (
            df_client_prices_taxes_filtered.withColumn(
                "rate_zpe3",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZPE3,
                            F.col("impuesto_val"),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_zpe4",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZPE4,
                            F.col("impuesto_val"),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_zpe5",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZPE5,
                            F.col("impuesto_val"),
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
        )
        .select(
            "pais_cd",
            "ruta_id",
            "cliente_id",
            "material_id",
            F.when(
                CONDITION_ZPE3,
                F.lit("ZPE3"),
            )
            .otherwise(
                F.when(
                    CONDITION_ZPE4,
                    F.lit("ZPE4"),
                ).otherwise(
                    F.when(
                        CONDITION_ZPE5,
                        F.lit("ZPE5"),
                    )
                )
            )
            .alias("taxId"),
            (
                F.when(
                    CONDITION_ZPE3,
                    F.col("rate_zpe3"),
                ).otherwise(
                    F.when(
                        CONDITION_ZPE4,
                        F.col("rate_zpe4"),
                    ).otherwise(
                        F.when(
                            CONDITION_ZPE5,
                            F.col("rate_zpe5"),
                        )
                    )
                )
                * 1000
            )
            .cast("integer")
            .alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(CONDITION_ZPE1)
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            (F.col("price_val") / 10).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_pe_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    df_final_pe_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_pe_taxes, main_columns_to_group, "left")

    return df_final_pe_taxes


def generate_gt_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    df_mwst = (
        df_client_prices_taxes.filter(
            (F.col("impuesto_id") == "MWST") & (F.col("price_id") == "ZPMA")
        )
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            F.lit("MWST").alias("taxId"),
            (F.col("impuesto_val") * 1000).cast("integer").alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(F.col("price_id") == "ZPMA")
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            (F.col("price_val") / 10).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_gt_taxes = df_mwst.groupBy(main_columns_to_group).agg(
        F.collect_list(F.struct(F.col("taxType"), F.col("taxId"), F.col("rate"))).alias(
            "taxes"
        )
    )

    df_final_gt_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_gt_taxes, main_columns_to_group, "left")

    return df_final_gt_taxes


def generate_sv_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    df_mwst = (
        df_client_prices_taxes.filter(
            (F.col("impuesto_id") == "MWST") & (F.col("price_id") == "ZPMA")
        )
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            F.lit("MWST").alias("taxId"),
            (F.col("impuesto_val") * 1000).cast("integer").alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(F.col("price_id") == "ZPMA")
        .select(
            F.col("pais_cd"),
            F.col("ruta_id"),
            F.col("cliente_id"),
            F.col("material_id"),
            (F.col("price_val")).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_sv_taxes = df_mwst.groupBy(main_columns_to_group).agg(
        F.collect_list(F.struct(F.col("taxType"), F.col("taxId"), F.col("rate"))).alias(
            "taxes"
        )
    )

    df_final_sv_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_sv_taxes, main_columns_to_group, "left")

    return df_final_sv_taxes


def generate_ni_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    """
    Nicaragua trabaja con cinco tipos de impuestos
    Donde luego de haberlo calculado previamente
    se da la forma para la estructura de mongo.
    """

    windowSpec = Window.partitionBy(main_columns_to_group)
    CONDITION_ISC1 = F.col("impuesto_id") == "ISC1"
    CONDITION_ISC2 = F.col("impuesto_id") == "ISC2"
    CONDITION_ISC3 = F.col("impuesto_id") == "ISC3"
    CONDITION_ZIEC = F.col("impuesto_id") == "ZIEC"
    CONDITION_MWST = F.col("impuesto_id") == "MWST"
    CONDITION_ZPMA = F.col("price_id") == "ZPMA"

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_ISC1
        | CONDITION_ISC2
        | CONDITION_ISC3
        | CONDITION_ZIEC
        | CONDITION_ZPMA
    )

    df_client_prices_taxes_general = (
        (
            df_client_prices_taxes_filtered.withColumn(
                "rate_isc1",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ISC1,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_isc2",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ISC2,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_isc3",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ISC3,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_ziec",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZIEC,
                            F.col("impuesto_val") * 10000000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
            .withColumn(
                "rate_mwst",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_MWST,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
        )
        .select(
            *main_columns_to_group,
            F.when(
                CONDITION_ISC1,
                F.lit("ISC1"),
            )
            .otherwise(
                F.when(
                    CONDITION_ISC2,
                    F.lit("ISC2"),
                ).otherwise(
                    F.when(
                        CONDITION_ISC3,
                        F.lit("ISC3"),
                    ).otherwise(
                        F.when(CONDITION_ZIEC, F.lit("ZIEC")).otherwise(
                            F.when(CONDITION_MWST, F.lit("MWST"))
                        )
                    )
                )
            )
            .alias("taxId"),
            (
                F.when(
                    CONDITION_ISC1,
                    F.col("rate_isc1"),
                ).otherwise(
                    F.when(
                        CONDITION_ISC2,
                        F.col("rate_isc2"),
                    ).otherwise(
                        F.when(
                            CONDITION_ISC3,
                            F.col("rate_isc3"),
                        ).otherwise(
                            F.when(CONDITION_ZIEC, F.col("rate_ziec")).otherwise(
                                F.when(CONDITION_MWST, F.col("rate_mwst"))
                            )
                        )
                    )
                )
            )
            .cast("integer")
            .alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(CONDITION_ZPMA)
        .select(
            *main_columns_to_group,
            (F.col("price_val")).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_pe_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    df_final_pe_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_pe_taxes, main_columns_to_group, "left")

    return df_final_pe_taxes


def generate_hn_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    """
    Honduras trabaja con los impuestos MWST y ZIDB
    Donde luego de haberlo calculado previamente
    se da la forma para la estructura de mongo.
    """

    windowSpec = Window.partitionBy(main_columns_to_group)
    CONDITION_MWST = F.col("impuesto_id") == "MWST"
    CONDITION_ZIDB = F.col("impuesto_id") == "ZIDB"
    CONDITION_ZPMA = F.col("price_id") == "ZPMA"

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_MWST | CONDITION_ZIDB | CONDITION_ZPMA
    )

    df_client_prices_taxes_general = (
        (
            df_client_prices_taxes_filtered.withColumn(
                "rate_mwst",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_MWST,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            ).withColumn(
                "rate_zidb",
                F.coalesce(
                    F.first(
                        F.when(
                            CONDITION_ZIDB,
                            F.col("impuesto_val") * 1000,
                        ),
                        True,
                    ).over(windowSpec),
                    F.lit(0),
                ),
            )
        )
        .select(
            *main_columns_to_group,
            (
                F.when(
                    CONDITION_MWST,
                    F.lit("MWST"),
                ).otherwise(
                    F.when(
                        CONDITION_ZIDB,
                        F.lit("ZIDB"),
                    )
                )
            ).alias("taxId"),
            (
                F.when(
                    CONDITION_MWST,
                    F.col("rate_mwst"),
                ).otherwise(
                    F.when(
                        CONDITION_ZIDB,
                        F.col("rate_zidb"),
                    )
                )
            )
            .cast("integer")
            .alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes.filter(CONDITION_ZPMA)
        .select(
            *main_columns_to_group,
            (F.col("price_val")).cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    df_general_pe_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    df_final_pe_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_pe_taxes, main_columns_to_group, "left")

    return df_final_pe_taxes


def generate_pr_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    """
    Puerto Rico trabaja con los impuestos ZIP1 (IVU) y ZIP2 (municipal)
    basados en la clasificación fiscal del cliente y del material.
    """
    windowSpec = Window.partitionBy(main_columns_to_group)

    CONDITION_ZIP1 = F.col("impuesto_id") == "ZIP1"
    CONDITION_ZIP2 = F.col("impuesto_id") == "ZIP2"
    CONDITION_ZPSI = F.col("price_id") == "ZPSI"

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_ZIP1 | CONDITION_ZIP2 | CONDITION_ZPSI
    )

    df_client_prices_taxes_general = (
        df_client_prices_taxes_filtered.withColumn(
            "rate_zip1",
            F.coalesce(
                F.first(
                    F.when(
                        CONDITION_ZIP1,
                        (
                            F.floor(
                                (
                                    F.col("price_val") * F.col("impuesto_val") * 1000
                                ).cast("long")
                                / 1000
                            )
                            * 1000
                        ).cast("long"),
                    ),
                    True,
                ).over(windowSpec),
                F.lit(0),
            ),
        )
        .withColumn(
            "rate_zip2",
            F.coalesce(
                F.first(
                    F.when(
                        CONDITION_ZIP2,
                        (
                            F.floor(
                                (
                                    F.col("price_val") * F.col("impuesto_val") * 1000
                                ).cast("long")
                                / 1000
                            )
                            * 1000
                        ).cast("long"),
                    ),
                    True,
                ).over(windowSpec),
                F.lit(0),
            ),
        )
        .select(
            *main_columns_to_group,
            F.when(CONDITION_ZIP1, F.lit("ZIP1"))
            .when(CONDITION_ZIP2, F.lit("ZIP2"))
            .alias("taxId"),
            F.when(CONDITION_ZIP1, F.col("rate_zip1"))
            .when(CONDITION_ZIP2, F.col("rate_zip2"))
            .cast("integer")
            .alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes_filtered.filter(CONDITION_ZPSI)
        .select(
            *main_columns_to_group,
            F.col("price_val").cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    print("Precios completos:")
    full_price.show(5)
    print("Esquema de precios completos:")
    full_price.printSchema()

    df_general_pr_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    print("Impuestos agrupados:")
    df_general_pr_taxes.show(5)
    print("Esquema de impuestos agrupados:")
    df_general_pr_taxes.printSchema()

    df_final_pr_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_pr_taxes, main_columns_to_group, "left")

    return df_final_pr_taxes


def generate_jm_taxes(
    df_client_materials: DataFrame, df_client_prices_taxes: DataFrame
) -> DataFrame:
    """
    Jamaica trabaja con los impuestos ZIJ1
    basados en la clasificación fiscal del cliente y del material.
    """
    windowSpec = Window.partitionBy(main_columns_to_group)

    CONDITION_ZIJ1 = F.col("impuesto_id") == "ZIJ1"
    CONDITION_ZCB1 = F.col("price_id") == "ZCB1"

    df_client_prices_taxes_filtered = df_client_prices_taxes.filter(
        CONDITION_ZIJ1 | CONDITION_ZCB1
    )

    df_client_prices_taxes_general = (
        df_client_prices_taxes_filtered.withColumn(
            "rate_zij1",
            F.coalesce(
                F.first(
                    F.when(
                        CONDITION_ZIJ1,
                        (
                         (F.col("impuesto_val")) * 1000
                        )
                    ),
                    True,
                ).over(windowSpec),
                F.lit(0),
            ),
        )
        .select(
            *main_columns_to_group,
            F.when(CONDITION_ZIJ1, F.lit("ZIJ1")).alias("taxId"),
            F.when(CONDITION_ZIJ1, F.col("rate_zij1")).alias("rate"),
            F.col("tipo_impuesto").alias("taxType"),
        )
        .dropDuplicates()
    )

    full_price = (
        df_client_prices_taxes_filtered.filter(CONDITION_ZCB1)
        .select(
            *main_columns_to_group,
            F.col("price_val").cast("integer").alias("full_price"),
        )
        .dropDuplicates()
    )

    print("Precios completos:")
    full_price.show(5)
    print("Esquema de precios completos:")
    full_price.printSchema()

    df_general_jm_taxes = df_client_prices_taxes_general.groupBy(
        main_columns_to_group
    ).agg(
        F.collect_list(
            F.struct(
                F.col("taxType"),
                F.col("taxId"),
                F.col("rate"),
            )
        ).alias("taxes")
    )

    print("Impuestos agrupados:")
    df_general_jm_taxes.show(5)
    print("Esquema de impuestos agrupados:")
    df_general_jm_taxes.printSchema()

    df_final_jm_taxes = df_client_materials.join(
        full_price, main_columns_to_group, "inner"
    ).join(df_general_jm_taxes, main_columns_to_group, "left")

    return df_final_jm_taxes


def calculate_ni_mwst_tax(
    price_universe_df: DataFrame, condition: str, formula_tax: str, formula_pricing: str
) -> DataFrame:

    price_with_taxes_df = (
        price_universe_df.filter(condition)
        .withColumn("impuesto_val", formula_tax["impuesto_val"])
        .groupBy(*main_columns_to_group, "impuesto_val")
        .agg(F.first("price_val").alias("price_val"))
    )

    price_with_taxes_df = price_with_taxes_df.select(
        *main_columns_to_group,
        F.round(formula_pricing["precio_con_impuesto"], 0).alias("precio_con_impuesto"),
    ).distinct()

    # Se asigna el nuevo monto a la tabla de precios
    price_universe_df = (
        price_universe_df.join(
            price_with_taxes_df, on=main_columns_to_group, how="left"
        )
        .withColumn(
            "price_val",
            F.when(F.col("precio_con_impuesto").isNull(), F.col("price_val")).otherwise(
                F.col("precio_con_impuesto")
            ),
        )
        .drop("precio_con_impuesto")
    )

    return price_universe_df


def set_ni_taxes_by_material(
    condition: str,
    material_unique: DataFrame,
    portfolio_df: DataFrame,
    column_to_join: str,
    base_prices_ni: DataFrame,
    formula: str,
    columns_to_select: str,
) -> DataFrame:

    df_with_group = material_unique.join(portfolio_df, on="material_id", how="left")
    base_prices_grupo = (
        base_prices_ni.select(column_to_join, *y2400_base_columns)
        .distinct()
        .filter(F.col(column_to_join) != "")
    )
    material_unique = (
        df_with_group.join(base_prices_grupo, on=column_to_join, how="left")
        .filter(condition)
        .withColumn("impuesto_val", formula["impuesto_val"])
    )
    return material_unique.select(*columns_to_select).distinct()


def calculate_ni_pricing_group(
    price_details_ni: DataFrame, tipo_tax: DataFrame, formula: str
) -> DataFrame:
    price_details_ni = price_details_ni.join(tipo_tax, on="material_id", how="left")

    price_details_ni = price_details_ni.withColumn(
        "precio_final_val",
        F.when(F.col("impuesto_val").isNull(), F.col("price_val")).otherwise(
            F.round(formula["precio_con_impuesto"], 0)
        ),
    )

    price_details_ni = (
        price_details_ni.withColumn(
            "precio_ultimo",
            F.when(F.col("impuesto_val").isNull(), F.col("price_val")).otherwise(
                F.col("precio_final_val")
            ),
        )
    ).drop("precio_final_val", "price_val")

    price_details_ni = price_details_ni.withColumnRenamed("precio_ultimo", "price_val")

    return price_details_ni.drop("impuesto_val")


def calculate_ni_taxes_group(
    taxes_ni: DataFrame,
    group: DataFrame,
    base_prices_ni: DataFrame,
    column_to_join: str,
    condition: str,
    formula: str,
) -> DataFrame:
    # traigo el grupo
    taxes_ni_with_grupo_material = taxes_ni.join(group, on="material_id", how="left")
    # traigo el precio base
    taxes_ni_with_grupo_material = taxes_ni_with_grupo_material.join(
        base_prices_ni, on=column_to_join, how="left"
    ).filter(condition)

    taxes_ni_with_grupo_material = taxes_ni_with_grupo_material.drop(
        "impuesto_id", "impuesto_val"
    )

    taxes_ni_with_grupo_material = taxes_ni_with_grupo_material.select(
        "*",
        F.col("impuesto_cd").alias("impuesto_id"),
        (formula["impuesto_val"]).alias("impuesto_val"),
    ).drop("impuesto_cd", "precio_base_val")

    return taxes_ni_with_grupo_material.drop(*y2400_extra_columns_taxes)


def calculate_hn_zidb_tax(
    taxes_hn: DataFrame,
    sku_volumen: DataFrame,
    base_prices_hn: DataFrame,
    condition: str,
    condition_column: str,
) -> DataFrame:
    columnas_comunes = (
        F.col("volumen_val")
        * F.col("unidades_por_paquete_val")
        * F.col("precio_base_val")
        * 10000
    )
    taxes_hn_zidb = (
        taxes_hn.drop("impuesto_id", "impuesto_val")
        .join(sku_volumen, on="material_id", how="left")  # mara
        .join(base_prices_hn, on=condition_column, how="left")  # y2400
        .filter(condition)
    )
    taxes_hn_zidb = taxes_hn_zidb.select(
        "*",
        F.col("impuesto_cd").alias("impuesto_id"),
        F.when(
            F.col("vol_unidad_de_medida_cd") == "L",
            F.round(columnas_comunes / F.col("unidad_de_medida_val"), 0),
        )
        .otherwise(
            F.when(
                F.col("vol_unidad_de_medida_cd") == "ML", F.round(columnas_comunes, 0)
            )
        )
        .alias("impuesto_val"),
    ).drop("impuesto_cd")

    return taxes_hn_zidb


def calculate_pr_prices_and_taxes(
    prices: DataFrame,
    knvi: DataFrame,
    mlan: DataFrame,
    config_taxes: DataFrame,
    exent_clients_pr_df: DataFrame,
) -> DataFrame:
    """
    Calcula los precios finales con impuestos para Puerto Rico, considerando clientes exentos.

    :param prices: DataFrame con los precios iniciales (price_val multiplicado por 10000)
    :param knvi: DataFrame con información de impuestos por cliente
    :param mlan: DataFrame con información de impuestos por material
    :param config_taxes: DataFrame con la configuración de impuestos
    :param exent_clients_pr_df: DataFrame con los clientes exentos de Puerto Rico
    :return: DataFrame con los precios actualizados incluyendo impuestos solo para Puerto Rico
    """

    # Obtenemos los valores de impuestos de la configuración
    zip1_tax_value = (
        config_taxes.filter(F.col("impuesto_cd") == "ZIP1")
        .select("impuesto_val")
        .first()[0]
    )
    zip2_tax_value = (
        config_taxes.filter(F.col("impuesto_cd") == "ZIP2")
        .select("impuesto_val")
        .first()[0]
    )

    # Filtramos solo los precios de Puerto Rico
    pr_prices = prices.filter(F.col("pais_cd") == "PR")

    # Seleccionamos solo las columnas necesarias de knvi y renombramos las columnas de join
    knvi_minimal = knvi.select(
        F.col("cliente_id").alias("knvi_cliente_id"),
        F.col("pais_cd").alias("knvi_pais_cd"),
        "ZIP1",
        "ZIP2",
    )

    # Seleccionamos solo las columnas necesarias de mlan y renombramos las columnas de join
    mlan_minimal = mlan.select(
        F.col("material_id").alias("mlan_material_id"),
        F.col("pais_cd").alias("mlan_pais_cd"),
        "TAXM1",
        "TAXM2",
    )

    # Seleccionamos solo las columnas necesarias de exent_clients_pr_df y renombramos la columna de join
    exent_minimal = exent_clients_pr_df.select(
        F.col("cliente_id").alias("exent_cliente_id"),
        "is_exempt_ZIP1",
        "is_exempt_ZIP2",
    )

    # Realizamos los joins con las versiones minimizadas de los DataFrames
    df = (
        pr_prices.join(
            knvi_minimal,
            (pr_prices.cliente_id == knvi_minimal.knvi_cliente_id)
            & (pr_prices.pais_cd == knvi_minimal.knvi_pais_cd),
            how="left",
        )
        .drop("knvi_cliente_id", "knvi_pais_cd")
        .join(
            mlan_minimal,
            (pr_prices.material_id == mlan_minimal.mlan_material_id)
            & (pr_prices.pais_cd == mlan_minimal.mlan_pais_cd),
            how="left",
        )
        .drop("mlan_material_id", "mlan_pais_cd")
        .join(
            exent_minimal,
            pr_prices.cliente_id == exent_minimal.exent_cliente_id,
            how="left",
        )
        .drop("exent_cliente_id")
    )

    # Calculamos los impuestos y el precio final, considerando clientes exentos
    df = (
        df.withColumn(
            "is_exempt_ZIP1", F.coalesce(F.col("is_exempt_ZIP1"), F.lit(False))
        )
        .withColumn("is_exempt_ZIP2", F.coalesce(F.col("is_exempt_ZIP2"), F.lit(False)))
        .withColumn(
            "ZIP1_rate",
            F.when(
                (F.col("ZIP1") == 1)
                & (F.col("TAXM1") != 0)
                & (~F.col("is_exempt_ZIP1")),
                F.lit(zip1_tax_value),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "ZIP1_tax", F.floor(F.col("price_val") * F.col("ZIP1_rate")).cast("integer")
        )
        .withColumn(
            "ZIP2_rate",
            F.when(
                (
                    # Casos donde se aplica 1%
                    (
                        (F.col("ZIP1") == 0)
                        & (F.col("ZIP2") == 1)
                        & (F.col("TAXM1") == 0)
                        & (F.col("TAXM2") == 1)
                    )
                    | (
                        (F.col("ZIP1") == 0)
                        & (F.col("ZIP2") == 1)
                        & (F.col("TAXM1") == 1)
                        & (F.col("TAXM2") == 1)
                    )
                    | (
                        (F.col("ZIP1") == 1)
                        & (F.col("ZIP2") == 1)
                        & (F.col("TAXM1") == 0)
                        & (F.col("TAXM2") == 1)
                    )
                    | (
                        (F.col("ZIP1") == 1)
                        & (F.col("ZIP2") == 1)
                        & (F.col("TAXM1") == 1)
                        & (F.col("TAXM2") == 1)
                    )
                )
                & (~F.col("is_exempt_ZIP2")),
                F.lit(0.01),
            )
            .when(
                (
                    # Casos donde se aplica config_impuestos.valor
                    (
                        (F.col("ZIP1") == 1)
                        & (F.col("ZIP2") == 0)
                        & (F.col("TAXM1") == 1)
                        & (F.col("TAXM2") == 0)
                    )
                    | (
                        (F.col("ZIP1") == 1)
                        & (F.col("ZIP2") == 0)
                        & (F.col("TAXM1") == 1)
                        & (F.col("TAXM2") == 1)
                    )
                    | (
                        (F.col("ZIP1") == 1)
                        & (F.col("ZIP2") == 1)
                        & (F.col("TAXM1") == 1)
                        & (F.col("TAXM2") == 0)
                    )
                )
                & (~F.col("is_exempt_ZIP2")),
                F.lit(zip2_tax_value),
            )
            .otherwise(F.lit(0)),
        )
        .withColumn(
            "ZIP2_tax", F.floor(F.col("price_val") * F.col("ZIP2_rate")).cast("integer")
        )
        .withColumn("total_tax", F.col("ZIP1_tax") + F.col("ZIP2_tax"))
        .withColumn("price_val_calculated", F.col("price_val") + F.col("total_tax"))
    )

    # Código de depuración comentado para pruebas futuras
    # display(df.filter(
    #     (F.col("ZIP1") == 1)  &  # Cambia este valor según necesites
    #     (F.col("ZIP2") == 1)  &
    #     (F.col("TAXM1") == 1) &
    #     (F.col("TAXM2") == 0)
    # ))

    return df


def calculate_jm_prices_and_taxes(
    prices: DataFrame,
    knvi: DataFrame,
    mlan: DataFrame,
    config_taxes: DataFrame,
    exent_clients_jm_df: DataFrame,
) -> DataFrame:
    """
    Calcula los precios finales con impuestos para Jamaica, considerando clientes exentos.

    :param prices: DataFrame con los precios iniciales (price_val multiplicado por 10000)
    :param knvi: DataFrame con información de impuestos por cliente
    :param mlan: DataFrame con información de impuestos por material
    :param config_taxes: DataFrame con la configuración de impuestos
    :param exent_clients_jm_df: DataFrame con los clientes exentos de Jamaica
    :return: DataFrame con los precios actualizados incluyendo impuestos solo para Jamaica
    """

    # Obtenemos los valores de impuestos de la configuración
    zij1_tax_value = (
        config_taxes.filter(F.col("impuesto_cd") == "ZIJ1")
        .select("impuesto_val")
        .first()[0]
    )

    # Filtramos solo los precios de Puerto Rico
    pr_prices = prices.filter(F.col("pais_cd") == "JM")

    # Seleccionamos solo las columnas necesarias de knvi y renombramos las columnas de join
    knvi_minimal = knvi.select(
        F.col("cliente_id").alias("knvi_cliente_id"),
        F.col("pais_cd").alias("knvi_pais_cd"),
        "ZIJ1",
    )

    # Seleccionamos solo las columnas necesarias de mlan y renombramos las columnas de join
    mlan_minimal = mlan.select(
        F.col("material_id").alias("mlan_material_id"),
        F.col("pais_cd").alias("mlan_pais_cd"),
        "TAXM1",
    )

    # Seleccionamos solo las columnas necesarias de exent_clients_pr_df y renombramos la columna de join
    exent_minimal = exent_clients_jm_df.select(
        F.col("cliente_id").alias("exent_cliente_id"),
        "is_exempt_ZIJ1",
    )

    # Realizamos los joins con las versiones minimizadas de los DataFrames
    df = (
        pr_prices.join(
            knvi_minimal,
            (pr_prices.cliente_id == knvi_minimal.knvi_cliente_id)
            & (pr_prices.pais_cd == knvi_minimal.knvi_pais_cd),
            how="left",
        )
        .drop("knvi_cliente_id", "knvi_pais_cd")
        .join(
            mlan_minimal,
            (pr_prices.material_id == mlan_minimal.mlan_material_id)
            & (pr_prices.pais_cd == mlan_minimal.mlan_pais_cd),
            how="left",
        )
        .drop("mlan_material_id", "mlan_pais_cd")
        .join(
            exent_minimal,
            pr_prices.cliente_id == exent_minimal.exent_cliente_id,
            how="left",
        )
        .drop("exent_cliente_id")
    )

    # Calculamos los impuestos y el precio final, considerando clientes exentos
    df = (
        df.withColumn(
            "is_exempt_ZIJ1", F.coalesce(F.col("is_exempt_ZIJ1"), F.lit(False))
        )
        .withColumn(
            "ZIJ1_rate",
            F.when(
                (F.col("ZIJ1") == 1)
                & (F.col("TAXM1") != 0)
                & (~F.col("is_exempt_ZIJ1")),
                F.lit(zij1_tax_value),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "ZIJ1_tax", F.floor(F.col("price_val") * F.col("ZIJ1_rate")).cast("integer")
        )
        .withColumn("total_tax", F.col("ZIJ1_tax"))
        .withColumn("price_val_calculated", F.col("price_val") + F.col("total_tax"))
    )

    return df

def add_pricing_extra_logic_sv(
    price_details_df: DataFrame, taxes_df: DataFrame
) -> DataFrame:
    taxes_sv_val = (
        taxes_df.filter(
            (F.col("organización_venta") == "SV01") & (F.col("impuesto") == "IVA")
        ).select(F.col("valor").cast("double").alias("impuesto_val"))
    ).first()[0]

    return price_details_df.withColumn(
        "price_val",
        F.round(
            F.col("price_val") * (1 + taxes_sv_val),
        ),
    )


def add_pricing_extra_logic_ni(
    price_details_df: DataFrame,
    taxes_df: DataFrame,
    units_per_box_df: DataFrame,
    base_prices_df: DataFrame,
) -> DataFrame:

    spark = get_spark()
    conf = get_current_conf()
    country_cd = conf.country_cd
    BRONZE_CATALOG = conf.bronze_catalog
    print(BRONZE_CATALOG)

    ISC1_CONDITION = (F.col("impuesto_cd") == "ISC1") & (F.col("fuente_cd") == "A581")
    ISC2_1_CONDITION = (F.col("impuesto_cd") == "ISC2") & (F.col("fuente_cd") == "A304")
    ISC2_2_CONDITION = (F.col("impuesto_cd") == "ISC2") & (F.col("fuente_cd") == "A579")
    ISC3_CONDITION = (F.col("impuesto_cd") == "ISC3") & (F.col("fuente_cd") == "A581")
    ZIEC_CONDITION = (F.col("impuesto_cd") == "ZIEC") & (F.col("fuente_cd") == "A508")
    GENERAL_CONDITION_APPLY = (
        (F.col("impuesto_1_bool"))
        & (F.col("clasificacion_fiscal_cd") != 0)
        & (F.col("impuesto_id") == "MWST")
    )

    col_impuesto_val = F.col("precio_base_val")
    col_unidad_precio = F.col("price_base_unit_cd")
    col_precio_val = F.col("price_val")
    col_impuesto_aplicado = F.col("impuesto_val")
    col_unidades_cajas = F.col("unidades_caja")
    price_details_ni = price_details_df

    bronze_client_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.knvi_{country_cd}", partition="KUNNR"
    )

    client_taxes = bronze_client_taxes.select(
        F.col("KUNNR").alias("cliente_id"),
        F.col("ALAND").alias("pais_cd"),
        F.col("TATYP").alias("impuesto_id"),
        F.col("TAXKD").alias("clasificacion_fiscal_cd"),
    ).distinct()

    bronze_material_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.mlan_{country_cd}",
        partition="MATNR",
    )

    material_taxes_df = (
        bronze_material_taxes.select(
            F.col("MATNR").alias("material_id"),
            F.col("ALAND").alias("pais_cd"),
            (F.col("TAXM1").cast("int") != 0).alias("impuesto_1_bool"),
        )
        .distinct()
        .fillna(False, subset=["impuesto_1_bool"])
    )

    config_taxes = (
        taxes_df.filter(F.col("pais") == "NI")
        .select(
            "*",
            F.col("pais").alias("pais_cd"),
            F.col("valor").cast("double").alias("impuesto_val"),
            F.col("impuesto").alias("impuesto_cd"),
        )
        .drop("valor", "pais", "impuesto", "organizacion_venta", "impuesto_id")
    )

    portfolio_ni = (
        price_details_df.join(
            units_per_box_df, on=["material_id", "ruta_id"], how="left"
        )
        .select(
            F.col("units_per_box_val").alias("unidades_caja"),
            F.col("material_id"),
            F.col("grupo_material_id").alias("grupo_material_cd"),
            F.col("grupo_articulo_id").alias("grupo_articulo_cd"),
        )
        .distinct()
    )

    base_prices_ni = base_prices_df.select(
        "fuente_cd",
        F.col("price_id").alias("impuesto_cd"),
        "material_id",
        "price_base_unit_cd",
        F.round(F.col("price_base_val") / 10000, 4).alias("precio_base_val"),
        *y2400_extra_columns,
    )

    MWST_tax_value = (
        config_taxes.filter(F.col("impuesto_cd") == "MWST")
        .select(F.col("impuesto_val"))
        .first()[0]
    )

    taxes_nicaragua_formula = {
        "mwst": {"impuesto_val": F.lit(MWST_tax_value)},
        "not_ziec": {"impuesto_val": col_impuesto_val / 1000},
        "ziec": {
            "impuesto_val": F.when(
                col_unidad_precio == "CS", col_impuesto_val
            ).otherwise(
                F.when(col_unidad_precio == "ST", col_unidades_cajas * col_impuesto_val)
            )
        },
    }

    pricing_nicaragua_formula = {
        "mwst": {"precio_con_impuesto": col_precio_val * (1 + col_impuesto_aplicado)},
        "not_ziec": {
            "precio_con_impuesto": col_precio_val * (1 + col_impuesto_aplicado)
        },
        "ziec": {
            "precio_con_impuesto": col_precio_val + (col_impuesto_aplicado * 10000)
        },
    }

    grupo_sku_portfolio = select_distinct(
        portfolio_ni, "grupo_material_cd", "material_id"
    )
    grupo_art_portfolio = select_distinct(
        portfolio_ni, "grupo_articulo_cd", "material_id"
    )
    sku_unidades_portfolio = select_distinct(
        portfolio_ni, "unidades_caja", "material_id"
    )

    ni_unique_material = select_distinct(price_details_ni, "material_id")

    tipo_1 = set_ni_taxes_by_material(
        ISC1_CONDITION,
        ni_unique_material,
        grupo_sku_portfolio,
        "grupo_material_cd",
        base_prices_ni,
        taxes_nicaragua_formula["not_ziec"],
        ["material_id", "impuesto_val"],
    )

    price_details_ni = calculate_ni_pricing_group(
        price_details_ni, tipo_1, pricing_nicaragua_formula["not_ziec"]
    )

    # Impuesto ISC2
    tipo_2_1 = set_ni_taxes_by_material(
        ISC2_1_CONDITION,
        ni_unique_material,
        sku_unidades_portfolio,
        "material_id",
        base_prices_ni,
        taxes_nicaragua_formula["not_ziec"],
        ["material_id", "impuesto_val"],
    )

    price_details_ni = calculate_ni_pricing_group(
        price_details_ni, tipo_2_1, pricing_nicaragua_formula["not_ziec"]
    )

    ni_unique_material_isc2 = ni_unique_material.join(
        tipo_2_1, on="material_id", how="anti"
    )

    tipo_2_2 = set_ni_taxes_by_material(
        ISC2_2_CONDITION,
        ni_unique_material_isc2,
        grupo_art_portfolio,
        "grupo_articulo_cd",
        base_prices_ni,
        taxes_nicaragua_formula["not_ziec"],
        ["material_id", "impuesto_val"],
    )

    price_details_ni = calculate_ni_pricing_group(
        price_details_ni, tipo_2_2, pricing_nicaragua_formula["not_ziec"]
    )

    # Impuesto ISC3
    tipo_3 = set_ni_taxes_by_material(
        ISC3_CONDITION,
        ni_unique_material,
        grupo_sku_portfolio,
        "grupo_material_cd",
        base_prices_ni,
        taxes_nicaragua_formula["not_ziec"],
        ["material_id", "impuesto_val"],
    )

    price_details_ni = calculate_ni_pricing_group(
        price_details_ni, tipo_3, pricing_nicaragua_formula["not_ziec"]
    )

    # Impuesto ZIEC
    tipo_4 = set_ni_taxes_by_material(
        ZIEC_CONDITION,
        ni_unique_material,
        sku_unidades_portfolio,
        "material_id",
        base_prices_ni,
        taxes_nicaragua_formula["ziec"],
        ["material_id", "impuesto_val", "unidades_caja"],
    )

    price_details_ni = calculate_ni_pricing_group(
        price_details_ni, tipo_4, pricing_nicaragua_formula["ziec"]
    )

    general_step = base_prices_ni.join(config_taxes, on=["impuesto_cd"], how="left")

    step_1 = price_details_ni.join(
        client_taxes, on=["cliente_id", "pais_cd"], how="left"
    ).join(material_taxes_df, on=["material_id", "pais_cd"], how="left")

    step_2 = step_1.join(general_step, ["material_id", "pais_cd"], "left")

    # Impuesto MWST
    step_2 = calculate_ni_mwst_tax(
        step_2,
        GENERAL_CONDITION_APPLY,
        taxes_nicaragua_formula["mwst"],
        pricing_nicaragua_formula["mwst"],
    )

    step_2 = step_2.select(
        *main_columns_to_group, F.col("price_val").alias("precio_final_val")
    ).distinct()

    price_details = (
        price_details_df.join(step_2, on=main_columns_to_group, how="left")
        .withColumn(
            "price_val",
            F.when(F.col("precio_final_val").isNull(), col_precio_val).otherwise(
                F.col("precio_final_val")
            ),
        )
        .drop("precio_final_val")
    )

    return price_details


def add_pricing_extra_logic_pr(
    price_details_df: DataFrame, taxes_df: DataFrame
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()

    country_cd = conf.country_cd
    original_columns = price_details_df.columns
    BRONZE_CATALOG = conf.bronze_catalog
    print(BRONZE_CATALOG)
    SILVER_PRICE_TAX_PR = conf.silver.tables.price_tax_pr

    pr_today = get_current_date_str("%Y%m%d")

    config_taxes_pr_df = taxes_df.filter(F.col("pais") == "PR").select(
        F.col("pais").alias("pais_cd"),
        F.col("valor").cast("double").alias("impuesto_val"),
        F.col("impuesto").alias("impuesto_cd"),
    )

    bronze_client_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.knvi_{country_cd}", partition="KUNNR"
    )

    client_taxes_pr_df = (
        bronze_client_taxes.select(
            F.col("KUNNR").alias("cliente_id"),
            F.col("ALAND").alias("pais_cd"),
            F.col("TATYP").alias("impuesto_id"),
            F.coalesce(F.col("TAXKD"), F.lit("0")).alias(
                "clasificacion_fiscal_cd"
            ),  # Reemplaza nulos con "0"
        )
        .filter(
            F.col("clasificacion_fiscal_cd").isin("0", "1")
        )  # Filtra solo valores "0" y "1"
        .groupBy("cliente_id", "pais_cd")
        .pivot("impuesto_id")  # Realiza el pivot con la columna 'impuesto_id'
        .agg(F.first("clasificacion_fiscal_cd"))
        .select(
            "cliente_id",
            "pais_cd",
            F.coalesce(F.col("ZIP1"), F.lit("0")).cast("integer").alias("ZIP1"),
            F.coalesce(F.col("ZIP2"), F.lit("0")).cast("integer").alias("ZIP2"),
        )
    )

    bronze_material_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.mlan_{country_cd}",
        partition="MATNR",
    )

    material_taxes_pr_df = (
        bronze_material_taxes.select(
            F.col("MATNR").alias("material_id"),
            F.col("ALAND").alias("pais_cd"),
            F.when(F.trim(F.col("TAXM1")) == "1", F.lit(1))
            .when(F.trim(F.col("TAXM1")) == "0", F.lit(0))
            .otherwise(None)
            .cast("integer")
            .alias("TAXM1"),
            F.when(F.trim(F.col("TAXM2")) == "1", F.lit(1))
            .when(F.trim(F.col("TAXM2")) == "0", F.lit(0))
            .otherwise(None)
            .cast("integer")
            .alias("TAXM2"),
        )
        .filter(
            (F.col("TAXM1").isin(0, 1) | F.col("TAXM2").isin(0, 1))
            & (F.col("TAXM1").isNotNull() | F.col("TAXM2").isNotNull())
        )
        .distinct()
    )

    config_taxes_pr_df = taxes_df.filter(F.col("pais") == "PR").select(
        F.col("pais").alias("pais_cd"),
        F.col("valor").cast("double").alias("impuesto_val"),
        F.col("impuesto").alias("impuesto_cd"),
    )

    bronze_exent_clients = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.knvl_{country_cd}",
        partition="KUNNR",
    )

    exent_clients_pr_df = bronze_exent_clients.filter(
        (F.col("DATAB") <= pr_today) & (F.col("DATBI") >= pr_today)
    ).select(
        F.col("KUNNR").alias("cliente_id"),
        F.col("ALAND").alias("pais_cd"),
        F.col("TATYP").alias("tipo_impuesto"),
        F.col("DATAB").alias("fecha_inicio"),
        F.col("DATBI").alias("fecha_fin"),
        (F.col("TATYP") == "ZIP1").alias("is_exempt_ZIP1"),
        (F.col("TATYP") == "ZIP2").alias("is_exempt_ZIP2"),
    )

    price_details_pr = calculate_pr_prices_and_taxes(
        price_details_df,
        client_taxes_pr_df,
        material_taxes_pr_df,
        config_taxes_pr_df,
        exent_clients_pr_df,
    )

    write_to_datalake(
        price_details_pr,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("partitionOverwriteMode", "dynamic")
        ),
        full_table_name=SILVER_PRICE_TAX_PR,
        full_table_path=resolve_full_table_path(SILVER_PRICE_TAX_PR),
        retention_days=7,
    )

    price_details_pr = price_details_pr.select(
        *[
            (
                price_details_df[c].alias(c)
                if c != "price_val"
                else F.col("price_val_calculated").alias("price_val")
            )
            for c in original_columns
        ]
    )

    return price_details_pr

def add_pricing_extra_logic_jm(
    price_details_df: DataFrame, taxes_df: DataFrame
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()

    country_cd = conf.country_cd
    original_columns = price_details_df.columns
    BRONZE_CATALOG = conf.bronze_catalog
    print(BRONZE_CATALOG)
    SILVER_PRICE_TAX_JM = conf.silver.tables.price_tax_jm

    jm_today = get_current_date_str("%Y%m%d")

    config_taxes_jm_df = taxes_df.filter(F.col("pais") == "JM").select(
        F.col("pais").alias("pais_cd"),
        F.col("valor").cast("double").alias("impuesto_val"),
        F.col("impuesto").alias("impuesto_cd"),
    )

    bronze_client_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.knvi_{country_cd}", partition="KUNNR"
    )

    client_taxes_jm_df = (
        bronze_client_taxes.select(
            F.col("KUNNR").alias("cliente_id"),
            F.col("ALAND").alias("pais_cd"),
            F.col("TATYP").alias("impuesto_id"),
            F.coalesce(F.col("TAXKD"), F.lit("0")).alias(
                "clasificacion_fiscal_cd"
            ),  # Reemplaza nulos con "0"
        )
        .filter(
            F.col("clasificacion_fiscal_cd").isin("0", "1")
        )  # Filtra solo valores "0" y "1"
        .groupBy("cliente_id", "pais_cd")
        .pivot("impuesto_id")  # Realiza el pivot con la columna 'impuesto_id'
        .agg(F.first("clasificacion_fiscal_cd"))
        .select(
            "cliente_id",
            "pais_cd",
            F.coalesce(F.col("ZIJ1"), F.lit("0")).cast("integer").alias("ZIJ1"),
        )
    )

    bronze_material_taxes = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.mlan_{country_cd}",
        partition="MATNR",
    )

    material_taxes_jm_df = (
        bronze_material_taxes.select(
            F.col("MATNR").alias("material_id"),
            F.col("ALAND").alias("pais_cd"),
            F.when(F.trim(F.col("TAXM1")) == "1", F.lit(1))
            .when(F.trim(F.col("TAXM1")) == "0", F.lit(0))
            .otherwise(None)
            .cast("integer")
            .alias("TAXM1"),
        )
        .filter(
            (F.col("TAXM1").isin(0, 1))
            & (F.col("TAXM1").isNotNull())
        )
        .distinct()
    )

    config_taxes_jm_df = taxes_df.filter(F.col("pais") == "JM").select(
        F.col("pais").alias("pais_cd"),
        F.col("valor").cast("double").alias("impuesto_val"),
        F.col("impuesto").alias("impuesto_cd"),
    )

    bronze_exent_clients = latest_by_version(
        full_table_name=f"{BRONZE_CATALOG}.sap_integration.knvl_{country_cd}",
        partition="KUNNR",
    )

    exent_clients_jm_df = bronze_exent_clients.filter(
        (F.col("DATAB") <= jm_today) & (F.col("DATBI") >= jm_today)
    ).select(
        F.col("KUNNR").alias("cliente_id"),
        F.col("ALAND").alias("pais_cd"),
        F.col("TATYP").alias("tipo_impuesto"),
        F.col("DATAB").alias("fecha_inicio"),
        F.col("DATBI").alias("fecha_fin"),
        (F.col("TATYP") == "ZIJ1").alias("is_exempt_ZIJ1"),
    )

    price_details_jm = calculate_jm_prices_and_taxes(
        price_details_df,
        client_taxes_jm_df,
        material_taxes_jm_df,
        config_taxes_jm_df,
        exent_clients_jm_df,
    )

    write_to_datalake(
        price_details_jm,
        (
            DataFrameWriterPlaceholder()
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("partitionOverwriteMode", "dynamic")
        ),
        full_table_name=SILVER_PRICE_TAX_JM,
        full_table_path=resolve_full_table_path(SILVER_PRICE_TAX_JM),
        retention_days=7,
    )

    price_details_jm = price_details_jm.select(
        *[
            (
                price_details_df[c].alias(c)
                if c != "price_val"
                else F.col("price_val_calculated").alias("price_val")
            )
            for c in original_columns
        ]
    )

    return price_details_jm

def add_taxes_extra_logic_ni(
    base_prices_df: DataFrame, config_taxes_df: DataFrame, taxes_df: DataFrame
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    country_cd = conf.country_cd
    PORTFOLIO_CENTRALIZADO = conf.silver.tables.portfolio_centralizado
    portfolio_per_country = f"{PORTFOLIO_CENTRALIZADO}_{country_cd}"
    columna_base_prices = ["impuesto_cd", "precio_base_val", "fuente_cd"]

    portfolio_ni = (
        spark.read.table(portfolio_per_country)
        .select(
            "cliente_id",
            "unidades_caja",
            "unidades_minimas",
            F.col("sku_id").alias("material_id"),
            F.col("grupo_mat").alias("grupo_material_cd"),
            F.col("grupo_art").alias("grupo_articulo_cd"),
        )
        .drop("sku_id", "grupo_mat", "grupo_art")
    )

    base_prices_ni = base_prices_df.filter("pais_cd == 'NI'").drop("pais_cd")
    config_taxes_ni = config_taxes_df.filter("pais =='NI'")

    grupo_sku_portfolio = select_distinct(
        portfolio_ni, "grupo_material_cd", "material_id"
    )
    grupo_art_portfolio = select_distinct(
        portfolio_ni, "grupo_articulo_cd", "material_id"
    )
    sku_unidades_portfolio = select_distinct(
        portfolio_ni, "unidades_caja", "material_id"
    )

    ISC1_CONDITION = (F.col("impuesto_cd") == "ISC1") & (F.col("fuente_cd") == "A581")
    ISC2_1_CONDITION = (F.col("impuesto_cd") == "ISC2") & (F.col("fuente_cd") == "A304")
    ISC2_2_CONDITION = (F.col("impuesto_cd") == "ISC2") & (F.col("fuente_cd") == "A579")
    ISC3_CONDITION = (F.col("impuesto_cd") == "ISC3") & (F.col("fuente_cd") == "A581")
    ZIEC_CONDITION = (F.col("impuesto_cd") == "ZIEC") & (F.col("fuente_cd") == "A508")

    col_impuesto_val = F.col("precio_base_val")
    col_unidad_precio = F.col("price_base_unit_cd")
    col_unidades_cajas = F.col("unidades_caja")

    taxes_nicaragua_formula = {
        "not_ziec": {"impuesto_val": col_impuesto_val / 1000},
        "ziec": {
            "impuesto_val": F.when(
                col_unidad_precio == "CS", col_impuesto_val
            ).otherwise(
                F.when(col_unidad_precio == "ST", col_unidades_cajas * col_impuesto_val)
            )
        },
    }

    taxes_ni = taxes_df.where(F.col("pais_cd") == "NI")

    base_prices_ni_isc1 = select_distinct(
        base_prices_ni, "grupo_material_cd", *columna_base_prices
    )

    isc1 = calculate_ni_taxes_group(
        taxes_ni,
        grupo_sku_portfolio,
        base_prices_ni_isc1,
        "grupo_material_cd",
        ISC1_CONDITION,
        taxes_nicaragua_formula["not_ziec"],
    )

    base_prices_ni_isc2_1 = select_distinct(
        base_prices_ni, "material_id", *columna_base_prices
    )

    isc2_1 = calculate_ni_taxes_group(
        taxes_ni,
        sku_unidades_portfolio,
        base_prices_ni_isc2_1,
        "material_id",
        ISC2_1_CONDITION,
        taxes_nicaragua_formula["not_ziec"],
    )

    taxes_ni_isc2_1_rest = taxes_ni.join(isc2_1, on=taxes_spine, how="anti")

    base_prices_ni_isc2_2 = select_distinct(
        base_prices_ni, "grupo_articulo_cd", *columna_base_prices
    )

    isc2_2 = calculate_ni_taxes_group(
        taxes_ni_isc2_1_rest,
        grupo_art_portfolio,
        base_prices_ni_isc2_2,
        "grupo_articulo_cd",
        ISC2_2_CONDITION,
        taxes_nicaragua_formula["not_ziec"],
    )

    base_prices_ni_isc3 = select_distinct(
        base_prices_ni, "grupo_material_cd", *columna_base_prices
    )

    isc3 = calculate_ni_taxes_group(
        taxes_ni,
        grupo_sku_portfolio,
        base_prices_ni_isc3,
        "grupo_material_cd",
        ISC3_CONDITION,
        taxes_nicaragua_formula["not_ziec"],
    )

    base_prices_ni_ziec = select_distinct(
        base_prices_ni, "material_id", *columna_base_prices, "price_base_unit_cd"
    )

    ziec = calculate_ni_taxes_group(
        taxes_ni,
        sku_unidades_portfolio,
        base_prices_ni_ziec,
        "material_id",
        ZIEC_CONDITION,
        taxes_nicaragua_formula["ziec"],
    )

    # COMMAND ----------

    # Union de los primeros cuatro impuestos de Nicaragua

    union_taxes_ni = (
        isc1.unionByName(isc2_1).unionByName(isc2_2).unionByName(isc3).unionByName(ziec)
    )

    union_taxes_ni_config = union_taxes_ni.drop(
        "impuesto_txt", "tipo_impuesto", "fuente_cd"
    ).join(
        config_taxes_ni.drop("impuesto_val"),
        on=["impuesto_id", "pais_cd", "organizacion_de_ventas_id"],
        how="inner",
    )

    union_taxes_unicos = union_taxes_ni_config.select(
        *taxes_spine, *impuestos_flags, "clasificacion_fiscal_cd"
    ).distinct()

    # Bloque de impuesto MWST

    taxes_ni_mwst = union_taxes_unicos.select(
        F.lit("MWST").alias("impuesto_id"),
        *taxes_spine,
        *impuestos_flags,
        "clasificacion_fiscal_cd",
    ).distinct()

    taxes_ni_mwst = taxes_ni_mwst.join(
        config_taxes_ni,
        on=["impuesto_id", "organizacion_de_ventas_id", "pais_cd"],
        how="inner",
    )

    # Union de todos los impuestos de Nicaragua
    taxes_ni = union_taxes_ni_config.unionByName(taxes_ni_mwst)

    return taxes_ni


def add_taxes_extra_logic_hn(
    base_prices_df: DataFrame,
    config_taxes_df: DataFrame,
    taxes_df: DataFrame,
    units_per_box: DataFrame,
    columnas_originales: list,
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    BRONZE_CATALOG = conf.bronze_catalog
    print(BRONZE_CATALOG)

    mwst_value = 0.18

    sku_volumen = (
        spark.read.table(f"{BRONZE_CATALOG}.sap_integration.mara")
        .select(
            F.col("MATNR").alias("material_id"),
            F.col("VOLUM").alias("volumen_val"),
            F.col("VOLEH").alias("vol_unidad_de_medida_cd"),
        )
        .distinct()
    )

    base_prices_hn = base_prices_df.filter("pais_cd == 'HN'").drop("pais_cd")
    config_taxes_hn = config_taxes_df.filter("pais =='HN'")

    taxes_hn = (
        taxes_df.filter("clasificacion_fiscal_cd !=0")
        .filter("impuesto_1_bool !=0")
        .filter("pais_cd =='HN'")
    )

    columnas_honduras = ["material_id", "ruta_id"]
    taxes_hn = taxes_hn.join(units_per_box, on=columnas_honduras, how="left")

    # Impuesto MWST
    HN_MWST_CONDITION = (F.col("grupo_material_cd") == "12") | (
        F.col("grupo_material_cd") == "27"
    )

    taxes_hn_mwst = (
        taxes_hn.select(
            "*",
            F.when(HN_MWST_CONDITION, F.lit(mwst_value))
            .otherwise(F.col("impuesto_val"))
            .alias("impuesto_mwst"),
        )
        .drop("impuesto_val")
        .select("*", F.col("impuesto_mwst").alias("impuesto_val"))
        .select(*columnas_originales)
    )

    # Impuesto ZIDB

    ZIDB_MAT_CONDITION = (F.col("impuesto_cd") == "ZIDB") & (
        F.col("fuente_cd") == "A508"
    )

    ZIDB_GP_MAT_CONDITION = (F.col("impuesto_cd") == "ZIDB") & (
        F.col("fuente_cd") == "A995"
    )

    taxes_hn_mat_zidb = calculate_hn_zidb_tax(
        taxes_hn,
        sku_volumen,
        base_prices_hn.drop("grupo_material_cd"),
        ZIDB_MAT_CONDITION,
        "material_id",
    ).select(*columnas_originales)
    # Me quedo con los registros que no encontraron
    # match con material_id, y con ello buscarlos
    # con el grupo material

    taxes_hn_left = taxes_hn.join(taxes_hn_mat_zidb, on=taxes_spine, how="anti")

    taxes_hn_grupmat_zidb = calculate_hn_zidb_tax(
        taxes_hn_left,
        sku_volumen,
        base_prices_hn.drop("material_id"),
        ZIDB_GP_MAT_CONDITION,
        "grupo_material_cd",
    ).select(*columnas_originales)

    taxes_hn = taxes_hn_mwst.unionByName(taxes_hn_mat_zidb).unionByName(
        taxes_hn_grupmat_zidb
    )

    taxes_hn = taxes_hn.drop("impuesto_txt", "tipo_impuesto", "fuente_cd").join(
        config_taxes_hn.drop("impuesto_val"),
        on=["impuesto_id", "pais_cd", "organizacion_de_ventas_id"],
        how="inner",
    )

    taxes_hn = taxes_hn.where(F.col("clasificacion_fiscal_cd") != "0").drop(
        *impuestos_flags
    )

    return taxes_hn


def add_taxes_extra_logic_ec(
    taxes_df: DataFrame,
) -> DataFrame:

    # Impuestos exclusivos de Ecuador
    return taxes_df.filter(
        ((F.col("impuesto_1_bool")) & (F.col("impuesto_id") == "ZIVE"))
        | ((F.col("impuesto_2_bool")) & (F.col("impuesto_id") == "ZIRE"))
        | ((F.col("impuesto_3_bool")) & (F.col("impuesto_id") == "ZICE"))
        | ((F.col("impuesto_4_bool")) & (F.col("impuesto_id") == "ZIC1"))
    )


def add_taxes_extra_logic_pr(
    taxes_df: DataFrame,
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    SILVER_PRICE_TAX_PR = conf.silver.tables.price_tax_pr
    taxes_pr = taxes_df

    # Seleccionamos las columnas necesarias de prices_tax_pr_df, incluyendo material_id y ruta_id
    prices_tax_pr_df = spark.read.table(SILVER_PRICE_TAX_PR).select(
        F.col("cliente_id").alias("price_cliente_id"),
        F.col("material_id").alias("price_material_id"),
        F.col("ruta_id").alias("price_ruta_id"),
        F.col("pais_cd").alias("price_pais_cd"),
        "ZIP1_rate",
        "ZIP2_rate",
    )

    # Unimos taxes_pr con prices_tax_pr_df usando todas las columnas relevantes
    taxes_pr = taxes_pr.join(
        prices_tax_pr_df,
        (taxes_pr.cliente_id == prices_tax_pr_df.price_cliente_id)
        & (taxes_pr.material_id == prices_tax_pr_df.price_material_id)
        & (taxes_pr.ruta_id == prices_tax_pr_df.price_ruta_id)
        & (taxes_pr.pais_cd == prices_tax_pr_df.price_pais_cd),
        how="left",
    )

    # Ajustamos los valores de impuesto según los rates calculados
    taxes_pr = taxes_pr.withColumn(
        "impuesto_val",
        F.when(F.col("impuesto_id") == "ZIP1", F.col("ZIP1_rate"))
        .when(F.col("impuesto_id") == "ZIP2", F.col("ZIP2_rate"))
        .otherwise(F.col("impuesto_val")),
    )

    # Eliminamos las columnas temporales y duplicadas
    columns_to_drop = [
        "price_cliente_id",
        "price_material_id",
        "price_ruta_id",
        "price_pais_cd",
        "ZIP1_rate",
        "ZIP2_rate",
    ]
    taxes_pr = taxes_pr.drop(*columns_to_drop)
    return taxes_pr


def sustitute_pr_prices(prices_engine_df: DataFrame) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    SILVER_PRICE_TAX_PR = conf.silver.tables.price_tax_pr

    prices_base_pr_df = spark.read.table(SILVER_PRICE_TAX_PR).select(
        "cliente_id",
        "material_id",
        "ruta_id",
        "pais_cd",
        F.col("price_val").alias("base_price_val"),
    )

    prices_engine_df = (
        prices_engine_df.alias("engine")
        .join(
            prices_base_pr_df.alias("base_pr"),
            on=["cliente_id", "material_id", "ruta_id", "pais_cd"],
            how="left",
        )
        .withColumn(
            "new_price_val",
            F.when(
                F.col("engine.pais_cd") == "PR", F.col("base_pr.base_price_val")
            ).otherwise(F.col("engine.price_val")),
        )
        .select(
            *[
                F.col(f"engine.{col}").alias(col)
                for col in prices_engine_df.columns
                if col != "price_val"
            ],
            F.col("new_price_val").alias("price_val"),
        )
    )

    return prices_engine_df

def add_taxes_extra_logic_jm(
    taxes_df: DataFrame,
) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    SILVER_PRICE_TAX_JM = conf.silver.tables.price_tax_jm
    taxes_jm = taxes_df

    # Seleccionamos las columnas necesarias incluyendo ZIJ1_rate en lugar de ZIJ1_tax
    prices_tax_jm_df = spark.read.table(SILVER_PRICE_TAX_JM).select(
        F.col("cliente_id").alias("price_cliente_id"),
        F.col("material_id").alias("price_material_id"),
        F.col("ruta_id").alias("price_ruta_id"),
        F.col("pais_cd").alias("price_pais_cd"),
        F.col("ZIJ1_rate").alias("new_impuesto_val")
    )

    # Guardamos todas las columnas excepto impuesto_val
    columns_to_keep = [col for col in taxes_jm.columns if col != "impuesto_val"]

    # Unimos y seleccionamos explícitamente las columnas
    taxes_jm = taxes_jm.join(
        F.broadcast(prices_tax_jm_df),
        (taxes_jm.cliente_id == prices_tax_jm_df.price_cliente_id)
        & (taxes_jm.material_id == prices_tax_jm_df.price_material_id)
        & (taxes_jm.ruta_id == prices_tax_jm_df.price_ruta_id)
        & (taxes_jm.pais_cd == prices_tax_jm_df.price_pais_cd),
        how="left"
    ).select(
        *columns_to_keep,
        F.coalesce(F.col("new_impuesto_val"), F.lit(0)).alias("impuesto_val")
    )

    return taxes_jm


def sustitute_jm_prices(prices_engine_df: DataFrame) -> DataFrame:
    spark = get_spark()
    conf = get_current_conf()
    SILVER_PRICE_TAX_JM = conf.silver.tables.price_tax_jm

    prices_base_jm_df = spark.read.table(SILVER_PRICE_TAX_JM).select(
        "cliente_id",
        "material_id",
        "ruta_id",
        "pais_cd",
        F.col("price_val").alias("base_price_val"),
    )

    prices_engine_df = (
        prices_engine_df.alias("engine")
        .join(
            prices_base_jm_df.alias("base_jm"),
            on=["cliente_id", "material_id", "ruta_id", "pais_cd"],
            how="left",
        )
        .withColumn(
            "new_price_val",
            F.when(
                F.col("engine.pais_cd") == "JM", F.col("base_jm.base_price_val")
            ).otherwise(F.col("engine.price_val")),
        )
        .select(
            *[
                F.col(f"engine.{col}").alias(col)
                for col in prices_engine_df.columns
                if col != "price_val"
            ],
            F.col("new_price_val").alias("price_val"),
        )
    )

    return prices_engine_df