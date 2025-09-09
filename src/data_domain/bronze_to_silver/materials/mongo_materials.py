# Databricks notebook source
# COMMAND ----------
import os
import pyspark.sql.functions as F
from pycoritas.connectors.mongo_db import (
    write_df_to_mongo_optimized,
    read_df_from_mongo,
    delete_df_from_mongo,
)
from src.project import task_init

# COMMAND ----------

spark, _, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
print(BRONZE_CATALOG)
MATERIAL_MASTER = conf.silver.tables.maestro_materiales
BLOCKED_MATERIAL_MASTER = conf.silver.tables.maestro_materiales_bloqueo

# COMMAND ----------
materials = spark.read.table(MATERIAL_MASTER).select(
    F.col("material_id").alias("material"),
    F.col("material_txt").alias("materialName"),
    # F.col("material_comercial_txt"),
    F.col("estatus_actual_txt").alias("currentStatus"),
    F.col("estatus_actualizacion_txt").alias("updateSatus"),
    F.col("ramo_cd").alias("ramo"),
    F.col("grupo_articulos_cd").alias("articleGroup"),
    F.col("material_antiguo_id").alias("oldMaterial"),
    F.col("unidad_medida_base_cd").alias("baseMeasurementUnit"),
    F.col("unidad_medida_pedido_cd").alias("baseMeasurementOrder"),
    F.col("peso_bruto_val").alias("grossWeight"),
    F.col("peso_neto_val").alias("netWeight"),
    F.col("unidad_medida_peso_cd").alias("unitMeasurementWeight"),
    F.col("volumen_val").alias("volume"),
    F.col("unidad_medida_volumen_cd").alias("uniteMeasurementVolume"),
    F.col("grupo_transporte_cd").alias("transportGroup"),
    F.col("longitud_material_val").alias("materialLength"),
    F.col("ancho_material_val").alias("materialWidth"),
    F.col("altura_material_val").alias("materialHeight"),
    F.col("unidad_dimension_cd").alias("unitDimension"),
    F.col("unidades_hectolitros_val").alias("UnitHectoliters"),
    F.col("cajas_12onz_factor_val").alias("boxFactor12onz"),
    F.col("material_caja_fisica_val").alias("boxConsolidated"),
    F.col("material_caja_8oz_val").alias("boxFactor8onz"),
    F.col("cajas_caribbean_factor_val").alias("boxCarribbeanFactor"),
    F.col("material_marca_cd").alias("materialBrand"),
    F.col("material_marca_txt").alias("materialBrandDesc"),
    F.col("material_categoria_cd").alias("materialCategory"),
    F.col("material_categoria_txt").alias("materialCategoryDesc"),
    F.col("material_tamanio_cd").alias("materialSize"),
    F.col("material_tamanio_txt").alias("materialSizeDesc"),
    F.col("material_envase_cd").alias("materialPack"),
    F.col("material_envase_txt").alias("materialPackDesc"),
    F.col("material_marca_extension_cd").alias("brandExtensionMaterial"),
    F.col("material_marca_extension_txt").alias("brandExtensionMaterialDesc"),
    F.col("material_negocio_cd").alias("materialBusiness"),
    F.col("material_negocio_txt").alias("materialBusiness"),
    F.col("beliv_cat_cd").alias("belivCategory"),
    F.col("beliv_cat_txt").alias("belivCategoryDesc"),
    F.col("material_segmento_cd").alias("segmentMaterial"),
    F.col("material_segmento_txt").alias("segmentMaterialDesc"),
    F.col("material_empaque_cd").alias("materialPackaging"),
    F.col("material_empaque_txt").alias("materialPackagingDesc"),
    F.col("franquicia_cd").alias("franquicia"),
    F.col("franquicia_txt").alias("franquiciaDesc"),
    F.col("material_sabor_cd").alias("flavorMaterial"),
    F.col("material_sabor_txt").alias("flavorMaterialDesc"),
    F.col("material_volumen_cd").alias("materialVolume"),
    F.col("material_volumen_txt").alias("materialVolumeDesc"),
    F.col("material_sub_categoria_cd").alias("materialSubCategory"),
    F.col("material_sub_categoria_txt").alias("materialSubCategoryDesc"),
    F.col("material_contenido_azucar_cd").alias("sugarContentMaterial"),
    F.col("material_contenido_azucar_txt").alias("sugarContentMaterialDesc"),
    F.col("material_tipo_cd").alias("materialType"),
    F.col("material_tipo_txt").alias("materialTypeDesc"),
    F.col("material_combos_cd").alias("materialCombo"),
    F.col("material_combos_txt").alias("materialComboDesc"),
    F.col("material_gerencial_cd").alias("managemetnMaterial"),
    F.col("material_gerencial_txt").alias("managemetnMaterialDesc"),
    F.col("fecha_creacion_dt").alias("creationDate"),
    F.col("usuario_creacion_txt").alias("creationUser"),
    F.col("fecha_modificacion_dt").alias("modificationDate"),
    F.col("usuario_modificacion_txt").alias("modificationUser"),
    F.col("bloqueo_comercial_bool").alias("commercialBlock"),
    F.lit("01").alias("sector"),
    F.col("empresa_id").alias("companyId"),
    F.col("fuente").alias("sourceId"),
)

write_df_to_mongo_optimized(
    materials.repartition(1024, "material"),
    "append",
    conf.mongo_dm.db,
    conf.mongo_dm.maestro_materiales,
    os.environ["MONGO_AD_URI"],
    "material",
    drop_index=False,
    max_batch_size="5120",
)

# COMMAND ----------
blocked_materials = (
    spark.read.table(BLOCKED_MATERIAL_MASTER)
    .select(
        F.col("empresa_id").alias("companyId"),
        F.col("fuente").alias("sourceId"),
        F.col("pais_cd").alias("country"),
        F.col("material_id").alias("material"),
        F.col("oficina_de_ventas_id").alias("salesOffice"),
        F.col("motivo_bloqueo_id").alias("blockReason"),
        F.col("motivo_bloqueo_txt").alias("blockReasonDesc"),
        F.col("fecha_validez_dt").alias("validityDate"),
        F.col("fecha_actualizacion_dt").alias("updateDate"),
    )
    .dropDuplicates(["material", "salesOffice"])
)

old_blocked_materials = read_df_from_mongo(
    conf.mongo_dm.db,
    conf.mongo_dm.maestro_materiales_bloqueo,
    os.environ["MONGO_AD_URI"],
)

write_df_to_mongo_optimized(
    blocked_materials.repartition(1024, "material"),
    "append",
    conf.mongo_dm.db,
    conf.mongo_dm.maestro_materiales_bloqueo,
    os.environ["MONGO_AD_URI"],
    "material,salesOffice",
    drop_index=False,
    max_batch_size="5120",
)

if not old_blocked_materials.isEmpty():
    ids_to_purge = old_blocked_materials.join(
        blocked_materials, ["material", "salesOffice"], "left_anti"
    ).select("_id")

    delete_df_from_mongo(
        ids_to_purge,
        "_id",
        conf.mongo_dm.db,
        conf.mongo_dm.maestro_materiales_bloqueo,
        os.environ["MONGO_AD_URI"],
    )