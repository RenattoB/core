"""Módulo para manejar las exclusiones específicas de Jamaica en el portafolio."""

import pyspark.sql.functions as F
from pycolines.core.databricks.utils import get_spark
from pycolines.core.utils.catalogs import get_current_conf
from pycoritas.utils.tz import get_current_date_str


def apply_portfolio_exclusions(client_portfolio_material_silver, dsd_vc_vph_table):
    """
    Aplica las exclusiones específicas al DataFrame del portafolio.
    """

    spark = get_spark()
    conf = get_current_conf()

    CURRENT_DATE = get_current_date_str("%Y%m%d")

    BRONZE_CATALOG = conf.bronze_catalog
    print(BRONZE_CATALOG)

    # Obtener mapeo de ruta a oficina y centro para JM
    ruta_oficina_centro = (
        spark.table(dsd_vc_vph_table)
        .join(
            spark.table(f"{BRONZE_CATALOG}.sap_integration.knvv"),
            (F.col("driver1") == F.col("kunnr"))
            & (F.col("sales_org") == F.col("vkorg")),
        )
        .select(
            F.col("route").alias("vph_route"),
            F.col("vkbur").alias("vph_vkbur"),
            F.col("VWERK").alias("vph_vwerk"),
        )
        .distinct()
    )

    # Obtener exclusiones por oficina
    exclusiones_oficina = (
        spark.table(f"{BRONZE_CATALOG}.sap_integration.kotg902")
        .filter(
            (F.col("kschl") == "ZJAM")
            & (F.col("datbi") >= CURRENT_DATE)
            & (F.col("datab") <= CURRENT_DATE)
        )
        .select(
            F.col("vkbur").alias("kotg902_office_id"),
            F.col("matnr").alias("kotg902_sku_id"),
        )
        .distinct()
    )

    # Obtener exclusiones por centro
    exclusiones_centro = (
        spark.table(f"{BRONZE_CATALOG}.sap_integration.kotg903")
        .filter(
            (F.col("kschl") == "ZJAM")
            & (F.col("datbi") >= CURRENT_DATE)
            & (F.col("datab") <= CURRENT_DATE)
        )
        .select(
            F.col("werks").alias("kotg903_center_id"),
            F.col("matnr").alias("kotg903_sku_id"),
        )
        .distinct()
    )

    silver_blocked_material_master = spark.table(
        conf.silver.tables.maestro_materiales_bloqueo
    ).select(
        F.col("oficina_de_ventas_id").alias("blocked_material_master_center_id"),
        F.col("material_id").alias("blocked_material_master_sku_id"),
    )

    # Aplicar los filtros de exclusión
    df_con_exclusiones = (
        client_portfolio_material_silver.join(
            ruta_oficina_centro, F.col("ruta_id") == F.col("vph_route")
        )
        .join(
            exclusiones_oficina,
            (F.col("vph_vkbur") == F.col("kotg902_office_id"))
            & (F.col("sku_id") == F.col("kotg902_sku_id")),
            "left",
        )
        .join(
            exclusiones_centro,
            (F.col("vph_vwerk") == F.col("kotg903_center_id"))
            & (F.col("sku_id") == F.col("kotg903_sku_id")),
            "left",
        )
        .join(
            silver_blocked_material_master,
            (F.col("vph_vkbur") == F.col("blocked_material_master_center_id"))
            & (F.col("sku_id") == F.col("blocked_material_master_sku_id")),
            "left",
        )
        .withColumn(
            "exclusion_flag",
            F.when(F.col("kotg902_sku_id").isNotNull(), F.lit(True))
            .when(F.col("kotg903_sku_id").isNotNull(), F.lit(True))
            .when(F.col("blocked_material_master_sku_id").isNotNull(), F.lit(True))
            .otherwise(F.lit(False)),
        )
        .select(*client_portfolio_material_silver.columns, "exclusion_flag")
    )

    return df_con_exclusiones
