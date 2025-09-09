# Databricks notebook source
# COMMAND ----------

from itertools import chain

import pyspark.sql.functions as F
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init
from pyspark.sql.window import Window

# COMMAND ----------

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
MATERIAL_MASTER = conf.silver.tables.maestro_materiales

country_cd = conf.country_cd.upper()

# COMMAND ----------
mara_table = f"{BRONZE_CATALOG}.sap_integration.mara"
makt_table = f"{BRONZE_CATALOG}.sap_integration.makt"
marm_table = f"{BRONZE_CATALOG}.sap_integration.marm"
zmm_skus_table = f"{BRONZE_CATALOG}.sap_integration.zmm_skus"
zskus_table = f"{BRONZE_CATALOG}.sap_integration.zskus"
y0891_table = f"{BRONZE_CATALOG}.sap_integration.y0891"
y0892_table = f"{BRONZE_CATALOG}.sap_integration.y0892"
y0893_table = f"{BRONZE_CATALOG}.sap_integration.y0893"
y0895_table = f"{BRONZE_CATALOG}.sap_integration.y0895"
y0896_table = f"{BRONZE_CATALOG}.sap_integration.y0896"
y0897_table = f"{BRONZE_CATALOG}.sap_integration.y0897"
y0898_table = f"{BRONZE_CATALOG}.sap_integration.y0898"
y0899_table = f"{BRONZE_CATALOG}.sap_integration.y0899"
y0900_table = f"{BRONZE_CATALOG}.sap_integration.y0900"
zmm_empaques_table = f"{BRONZE_CATALOG}.sap_integration.zmm_empaques"
zmm_marcas_table = f"{BRONZE_CATALOG}.sap_integration.zmm_marcas"
zmm_tamanios_table = f"{BRONZE_CATALOG}.sap_integration.zmm_tamanios"
zmm_sabores_table = f"{BRONZE_CATALOG}.sap_integration.zmm_sabores"
zmm_segmentos_table = f"{BRONZE_CATALOG}.sap_integration.zmm_segmentos"
zmm_tipos_table = f"{BRONZE_CATALOG}.sap_integration.zmm_tipos"

material_type_dict = {
    "AA": "Producto Terminado",
    "BA": "Producto Terminado",
    "EN": "Embalaje",
    "CA": "Embalaje",
}

material_type_map = F.create_map(
    [F.lit(k) for k in chain(*material_type_dict.items())],
)

window_material_unique_spec = Window.partitionBy("material_id").orderBy(
    F.when(F.col("material_antiguo_id").isNotNull(), 1).otherwise(0).desc()
)

materials_info = (
    spark.read.table(mara_table)
    .select(
        F.col("MATNR").alias("material_id"),
        F.col("VPSTA").alias("estatus_actual_txt"),
        F.col("PSTAT").alias("estatus_actualizacion_txt"),
        F.col("MBRSH").alias("ramo_cd"),
        F.col("MATKL").alias("grupo_articulos_cd"),
        F.col("BISMT").alias("material_antiguo_id"),
        F.col("MEINS").alias("unidad_medida_base_cd"),
        F.trim("BSTME").alias("unidad_medida_pedido_cd"),
        F.col("BRGEW").cast("float").alias("peso_bruto_val"),
        F.col("NTGEW").cast("float").alias("peso_neto_val"),
        F.trim("GEWEI").alias("unidad_medida_peso_cd"),
        F.col("VOLUM").cast("float").alias("volumen_val"),
        F.trim("VOLEH").alias("unidad_medida_volumen_cd"),
        F.trim("TRAGR").alias("grupo_transporte_cd"),
        F.col("LAENG").cast("float").alias("longitud_material_val"),
        F.col("BREIT").cast("float").alias("ancho_material_val"),
        F.col("HOEHE").cast("float").alias("altura_material_val"),
        F.trim("MEABM").alias("unidad_dimension_cd"),
        F.col("MTART").alias("material_tipo_cd"),
        F.coalesce(
            material_type_map.getItem(F.substring(F.col("MATNR"), 1, 2)), F.lit("Otros")
        ).alias("material_tipo_txt"),
        F.col("ERSDA").alias("fecha_creacion_dt"),
        F.col("ERNAM").alias("usuario_creacion_txt"),
        F.col("LAEDA").alias("fecha_modificacion_dt"),
        F.col("AENAM").alias("usuario_modificacion_txt"),
        (F.trim("MSTAV") != "").alias("bloqueo_comercial_bool"),
    )
    .distinct()
    .withColumn("rn", F.row_number().over(window_material_unique_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

material_names = (
    spark.read.table(makt_table)
    .groupBy("MATNR")
    .pivot("SPRAS", ["S", "E"])
    .agg(F.first("MAKTX"))
    .select(
        F.col("MATNR").alias("material_id"),
        F.col("S").alias("material_txt"),
        F.col("E").alias("material_en_txt"),
    )
)

materials_master = materials_info.join(material_names, on="material_id", how="left")

# COMMAND ----------
# specific material information
material_margins = spark.read.table(zmm_skus_table).select(
    F.col("COD_MAT").alias("material_id"),
    F.col("C12ONZ").cast("float").alias("cajas_12onz_factor_val"),
    F.col("CFCARIB").cast("float").alias("cajas_caribbean_factor_val"),
    F.col("COD_ADIC1").alias("material_negocio_cd"),
    F.col("COD_ADIC2").alias("material_sub_categoria_cd"),
    F.col("COD_ADIC3").alias("material_contenido_azucar_cd"),
    F.col("COD_CATBELIV").alias("beliv_cat_cd"),
    F.col("COD_CATFRAN").alias("franquicia_cd"),
    F.col("COD_COMBOS").alias("material_combos_cd"),
    F.col("COD_EMPAQ").alias("material_empaque_cd"),
    F.col("COD_EXT").alias("material_marca_extension_cd"),
    F.col("COD_MAR").alias("material_marca_cd"),
    F.col("COD_MAT_ENV").alias("material_envase_cd"),
    F.col("COD_SABOR").alias("material_sabor_cd"),
    F.col("COD_SEG").alias("material_segmento_cd"),
    F.col("COD_TAMANIO").alias("material_tamanio_cd"),
    F.col("COD_TIPO").alias("material_categoria_cd"),
    F.coalesce(
        F.col("COD_TIPO"),
        F.col("COD_MAR"),
        F.col("COD_MAT_ENV"),
        F.col("COD_TAMANIO"),
    ).alias("material_gerencial_cd"),
    F.col("COD_VOLUMEN").alias("material_volumen_cd"),
    F.col("DES_PRO30").alias("material_comercial_txt"),
)

materials_master = materials_master.join(material_margins, on="material_id", how="left")

# COMMAND ----------
# additional conversion factors
material_conversion_factors = spark.read.table(zskus_table).select(
    F.col("MATNR").alias("material_id"),
    F.col("CONV_CAJ_CONSO").cast("float").alias("material_consolidado_val"),
    F.col("CONV_8_ONZAS").cast("float").alias("material_caja_8oz_val"),
    F.col("CONV_HECTO_LITRO").cast("float").alias("unidades_hectolitros_val"),
)

materials_master = materials_master.join(
    material_conversion_factors, on="material_id", how="left"
)

material_physical_conversion_factor = (
    spark.table(marm_table)
    .filter(F.col("MEINH") == "CS")
    .select(
        F.col("UMREZ").cast("float").alias("conversion_factor_val"),
        F.col("MATNR").alias("material_id"),
    )
    .distinct()
)

materials_master = (
    materials_master.join(
        material_physical_conversion_factor, on="material_id", how="left"
    )
    .withColumn(
        "material_caja_fisica_val",
        F.when(
            F.col("conversion_factor_val").isNotNull(),
            1 / F.col("conversion_factor_val"),
        ).otherwise(F.lit(1)),
    )
    .drop("conversion_factor_val")
)


# COMMAND ----------
# complementary info construction

# franchise info
franchise_info = spark.read.table(y0891_table).select(
    F.col("DES_CATFRAN").alias("franquicia_txt"),
    F.col("COD_CATFRAN").alias("franquicia_cd"),
)

materials_master = materials_master.join(franchise_info, on="franquicia_cd", how="left")

# categories info
grouped_categories = spark.read.table(y0892_table).select(
    F.col("DES_CATBELIV").alias("beliv_cat_txt"),
    F.col("COD_CATBELIV").alias("beliv_cat_cd"),
)

materials_master = materials_master.join(
    grouped_categories, on="beliv_cat_cd", how="left"
)

# packaging info
packaging_info = spark.read.table(y0893_table).select(
    F.col("DES_MAT_ENV").alias("material_envase_txt"),
    F.col("COD_MAT_ENV").alias("material_envase_cd"),
)

materials_master = materials_master.join(
    packaging_info, on="material_envase_cd", how="left"
)

# combos info
combos = spark.read.table(y0895_table).select(
    F.col("DES_COMB10").alias("material_combos_txt"),
    F.col("COD_COMBOS").alias("material_combos_cd"),
)

materials_master = materials_master.join(combos, on="material_combos_cd", how="left")

# material contents
contents = spark.read.table(y0896_table).select(
    F.col("DES_VOLUMEN").alias("material_volumen_txt"),
    F.col("COD_VOLUMEN").alias("material_volumen_cd"),
)

materials_master = materials_master.join(contents, on="material_volumen_cd", how="left")

# material descriptions and contents
turn = spark.read.table(y0897_table).select(
    F.col("DES_ADIC1").alias("material_negocio_txt"),
    F.col("COD_ADIC1").alias("material_negocio_cd"),
)

materials_master = materials_master.join(turn, on="material_negocio_cd", how="left")

sub_category = spark.read.table(y0898_table).select(
    F.col("DES_ADIC2").alias("material_sub_categoria_txt"),
    F.col("COD_ADIC2").alias("material_sub_categoria_cd"),
)

materials_master = materials_master.join(
    sub_category, on="material_sub_categoria_cd", how="left"
)

sugar_content = spark.read.table(y0899_table).select(
    F.col("DES_ADIC3").alias("material_contenido_azucar_txt"),
    F.col("COD_ADIC3").alias("material_contenido_azucar_cd"),
)

materials_master = materials_master.join(
    sugar_content, on="material_contenido_azucar_cd", how="left"
)

extension = spark.read.table(y0900_table).select(
    F.col("DES_EXT").alias("material_marca_extension_txt"),
    F.col("COD_EXT").alias("material_marca_extension_cd"),
)

materials_master = materials_master.join(
    extension, on="material_marca_extension_cd", how="left"
)

# COMMAND ----------
# material package descriptions
package_brand = spark.read.table(zmm_empaques_table).select(
    F.col("DES_EMPAQUE").alias("material_empaque_txt"),
    F.col("COD_EMPAQUE").alias("material_empaque_cd"),
)

materials_master = materials_master.join(
    package_brand, on="material_empaque_cd", how="left"
)

# material brand descriptions
material_brand = spark.read.table(zmm_marcas_table).select(
    F.col("DES_MAR").alias("material_marca_txt"),
    # F.col("DES_MAR").alias("material_gerencial_txt"),
    F.col("COD_MAR").alias("material_marca_cd"),
)

materials_master = materials_master.join(
    material_brand, on="material_marca_cd", how="left"
)

# sizing
material_sizing = spark.read.table(zmm_tamanios_table).select(
    F.col("DES_TAMANIO").alias("material_tamanio_txt"),
    F.col("COD_TAMANIO").alias("material_tamanio_cd"),
)

materials_master = materials_master.join(
    material_sizing, on="material_tamanio_cd", how="left"
)

# flavours
material_flavours = spark.read.table(zmm_sabores_table).select(
    F.col("DES_SABOR").alias("material_sabor_txt"),
    F.col("COD_SABOR").alias("material_sabor_cd"),
)

materials_master = materials_master.join(
    material_flavours, on="material_sabor_cd", how="left"
)

# segments
material_segments = spark.read.table(zmm_segmentos_table).select(
    F.col("DES_SEGMENTO").alias("material_segmento_txt"),
    F.col("COD_SEGMENTO").alias("material_segmento_cd"),
)

materials_master = materials_master.join(
    material_segments, on="material_segmento_cd", how="left"
)

# types

material_types = spark.read.table(zmm_tipos_table).select(
    F.col("DES_TIPO").alias("material_categoria_txt"),
    F.col("COD_TIPO").alias("material_categoria_cd"),
)

material_translates = spark.table(
    f"{BRONZE_CATALOG}.capullo.config_categoria_material_en"
).select(
    F.col("material_categoria_cd"),
    F.trim(F.col("material_categoria_txt_en")).alias("material_categoria_en_txt"),
)

materials_master = materials_master.join(
    material_types, on="material_categoria_cd", how="left"
).join(material_translates, on="material_categoria_cd", how="left")

# COMMAND ----------
# materials_master = infer_country(materials_master, "oficina_de_ventas_id")

# organize columns in the the same order as current master
materials_master = materials_master.select(
    # F.lit("pais_cd"), # pais_cd cannot be inferred from the office, as it doesn't exist
    F.col("material_id"),
    F.col("material_txt"),
    F.col("material_en_txt"),
    F.col("material_comercial_txt"),
    F.col("estatus_actual_txt"),
    F.col("estatus_actualizacion_txt"),
    F.col("ramo_cd"),
    F.col("grupo_articulos_cd"),
    # we need to replicate the column grupo_articulos_cd to avoid generating
    # problems if someone already migrated to use the original column
    F.col("grupo_articulos_cd").alias("material_mpt_id"),
    F.col("material_antiguo_id"),
    F.col("unidad_medida_base_cd"),
    F.col("unidad_medida_pedido_cd"),
    F.col("peso_bruto_val"),
    F.col("peso_neto_val"),
    F.col("unidad_medida_peso_cd"),
    F.col("volumen_val"),
    F.col("unidad_medida_volumen_cd"),
    F.col("grupo_transporte_cd"),
    F.col("longitud_material_val"),
    F.col("ancho_material_val"),
    F.col("altura_material_val"),
    F.col("unidad_dimension_cd"),
    F.col("unidades_hectolitros_val"),
    F.col("cajas_12onz_factor_val"),
    F.col("material_consolidado_val"),
    F.col("material_caja_fisica_val"),
    F.col("material_caja_8oz_val"),
    F.col("cajas_caribbean_factor_val"),
    F.col("material_marca_cd"),
    F.col("material_marca_txt"),
    F.col("material_categoria_cd"),
    F.col("material_categoria_txt"),
    F.col("material_categoria_en_txt"),
    F.col("material_tamanio_cd"),
    F.col("material_tamanio_txt"),
    F.col("material_envase_cd"),
    F.col("material_envase_txt"),
    F.col("material_marca_extension_cd"),
    F.col("material_marca_extension_txt"),
    F.col("material_negocio_cd"),
    F.col("material_negocio_txt"),
    F.col("beliv_cat_cd"),
    F.col("beliv_cat_txt"),
    # F.col("beliv_subcat_txt"), # this should come from t134t, but there's no way to map it
    F.col("material_segmento_cd"),
    F.col("material_segmento_txt"),
    F.col("material_empaque_cd"),
    F.col("material_empaque_txt"),
    F.col("franquicia_cd"),
    F.col("franquicia_txt"),
    F.col("material_sabor_cd"),
    F.col("material_sabor_txt"),
    F.col("material_volumen_cd"),
    F.col("material_volumen_txt"),
    F.col("material_sub_categoria_cd"),
    F.col("material_sub_categoria_txt"),
    F.col("material_contenido_azucar_cd"),
    F.col("material_contenido_azucar_txt"),
    F.col("material_tipo_cd"),
    F.col("material_tipo_txt"),
    F.col("material_combos_cd"),
    F.col("material_combos_txt"),
    F.col("material_gerencial_cd"),
    F.coalesce(
        F.col("material_marca_txt"),
        F.col("material_envase_txt"),
        F.col("material_tamanio_txt"),
    ).alias("material_gerencial_txt"),
    F.col("fecha_creacion_dt"),
    F.col("usuario_creacion_txt"),
    F.col("fecha_modificacion_dt"),
    F.col("usuario_modificacion_txt"),
    F.col("bloqueo_comercial_bool"),
    F.lit("CBC").alias("empresa_id"),
    F.lit("SAP_ECC").alias("fuente"),
).dropDuplicates(["material_id"])

table_path = resolve_full_table_path(MATERIAL_MASTER)
write_to_datalake(
    materials_master,
    (DataFrameWriterPlaceholder().mode("overwrite").option("overwriteSchema", "true")
     .option("delta.autoOptimize.optimizeWrite", "true")
     .option("delta.autoOptimize.autoCompact", "true")
     ),
    full_table_name=MATERIAL_MASTER,
    full_table_path=table_path,
    retention_days=7,
)

# Optimizar tabla
spark.sql(f"OPTIMIZE {MATERIAL_MASTER}")
