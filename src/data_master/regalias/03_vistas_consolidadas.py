# Databricks notebook source
# COMMAND ----------

from src.project import task_init

spark, _, conf, docs = task_init()

# COMMAND ----------
print(f"Notebook + configuration params:\n {conf.params}")

invoice_royalties_table = conf.silver.tables.maestro_regalias_consolidado
invoice_royalties_rls = conf.silver.tables.maestro_regalias_rls
vw_volumen_desplazado = conf.commercial.tables.vw_volumen_desplazado
maestro_cliente_rls = conf.silver.tables.maestro_cliente_rls

paises_activos = list(conf.params.facturacion.paises_activos_regalias)

# COMMAND ----------
view_ddl = f"CREATE OR REPLACE VIEW {invoice_royalties_table} AS ("

for pais in paises_activos:
    view_ddl += f"""
    SELECT * FROM {invoice_royalties_table}_{pais.lower()}
    UNION ALL"""

view_ddl = view_ddl.rstrip("UNION ALL") + ")"
print(view_ddl)
display(spark.sql(view_ddl))
print(f"Vista creada: {invoice_royalties_table}")

# COMMAND ----------
vw_creation_query_blocks = [
    """CREATE OR REPLACE VIEW {{view_full_name}}
        {{view_description}}
       AS
       WITH facturacion AS (
        SELECT
            sociedad_de_ventas_id,
            organizacion_de_ventas_id,
            canal_de_distribucion_cd,
            sector_cd,
            oficina_de_ventas_id,
            cliente_id,
            notas_credito_debito_val,
            ingreso_real_facturado_sin_impuesto_val,
            ingreso_referencia_pais_sin_impuesto_val,
            ingreso_referencia_pais_con_impuesto_val,
            ingreso_oficina_sin_impuesto_val, 
            facturacion_neta_sin_impuesto_val,
            facturacion_neta_con_impuesto_val,
            motivo_pedido_cd,
            'facturacion' AS `transaccion_cd`,
            NULL AS tipo_regalia_cd,
            NULL AS tipo_utilizacion_cd,
            CAST(fecha_factura_dt AS DATE) AS fecha_factura_dt,
            DAYOFWEEK(CAST(fecha_factura_dt AS DATE)) AS dia_semana_cd,
            MONTH(CAST(fecha_factura_dt AS DATE)) AS mes_cd,
            YEAR(CAST(fecha_factura_dt AS DATE)) AS anio_cd,
            material_principal_id,
            material_id,
            COALESCE(unidades_qty, 0) AS unidades_qty,
            COALESCE(cajas_fisicas_val, 0) AS cajas_fisicas_val,
            COALESCE(cajas_8oz_val, 0) AS cajas_8oz_val
        FROM
        silver_{env}.cbc_master.maestro_facturacion_latest
        ),
        regalias AS (
        SELECT
            sociedad_de_ventas_id,
            organizacion_de_ventas_id,
            canal_de_distribucion_cd,
            sector_cd,
            oficina_de_ventas_id,
            cliente_id,
            0 AS notas_credito_debito_val,
            0 AS ingreso_real_facturado_sin_impuesto_val,
            0 AS ingreso_referencia_pais_sin_impuesto_val,
            0 AS ingreso_referencia_pais_con_impuesto_val,
            0 AS ingreso_oficina_sin_impuesto_val, 
            0 AS facturacion_neta_sin_impuesto_val,
            0 AS facturacion_neta_con_impuesto_val,
            motivo_pedido_cd,
            'regalias' AS `transaccion_cd`,
            tipo_regalia_cd,
            tipo_utilizacion_cd,
            CAST(fecha_factura_dt AS DATE) AS fecha_factura_dt,
            DAYOFWEEK(CAST(fecha_factura_dt AS DATE)) AS dia_semana_cd,
            MONTH(CAST(fecha_factura_dt AS DATE)) AS mes_cd,
            YEAR(CAST(fecha_factura_dt AS DATE)) AS anio_cd,
            material_principal_id,
            material_id,
            COALESCE(unidades_qty, 0) AS unidades_qty,
            COALESCE(cajas_fisicas_val, 0) AS cajas_fisicas_val,
            COALESCE(cajas_8oz_val, 0) AS cajas_8oz_val
        FROM
        silver_{env}.cbc_master.maestro_regalias
        )
    SELECT * FROM facturacion
    UNION ALL
    SELECT * FROM regalias
     """
]

# COMMAND ----------

catalog = f"commercial_{conf.env}"

# COMMAND ----------

unity_params = {
    "catalog": catalog,
    "env": conf.env,
    "container_name": conf.dls.containers.dls_data,
    "storage_account_name": conf.dls.storage_account,
    "view_name": f"{catalog}.facturacion_public.volumen_desplazado",
}

# COMMAND ----------

catalogs = [unity_params]

for block in vw_creation_query_blocks:
    # Unity
    view_ddl_template = block.format(**unity_params)
    view_ddl = docs.apply_databricks_view_metadata(
        view_ddl_template=view_ddl_template,
        view_full_name=unity_params["view_name"],
    )
    spark.sql(view_ddl)


# COMMAND ----------

# Adding the RLS view steps

CLIENTE_UNIFICADO_RLS_VIEW_NAME = (
    maestro_cliente_rls
)

MATERIAL_RLS_VIEW_NAME = (
    f"silver_{conf.env}.cbc_master_rls.maestro_material_rls"
)

DESPLAZADO_RLS_VIEW_NAME = (
    f"commercial_{conf.env}.facturacion_public_rls.volumen_desplazado_rls"
)

view_name = DESPLAZADO_RLS_VIEW_NAME

view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS (
    SELECT fact.* FROM commercial_{conf.env}.facturacion_public.volumen_desplazado fact
    INNER JOIN {CLIENTE_UNIFICADO_RLS_VIEW_NAME} cli
    USING (cliente_id)
    INNER JOIN {MATERIAL_RLS_VIEW_NAME} mat
    USING (material_id)
    )
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_name,
)
spark.sql(view_ddl)


# COMMAND ----------

# TODO: deprecate views starting with vw_
view_full_name = vw_volumen_desplazado
view_ddl_template = f"""
    CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}}
    AS SELECT * FROM {view_full_name.replace("vw_", "")}
"""
view_ddl = docs.apply_databricks_view_metadata(
    view_ddl_template=view_ddl_template,
    view_full_name=view_full_name,
)
spark.sql(view_ddl)

