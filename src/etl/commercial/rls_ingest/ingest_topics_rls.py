# Databricks notebook source
"""
Este notebook crea y configura vistas permanentes en Databricks utilizando un proceso ETL modular
y un enfoque funcional. Para cada tarea se ejecuta un DDL (CREATE OR REPLACE VIEW) mediante spark.sql(),
lo que garantiza que la vista se registre de forma permanente en el catálogo y sea visible en el lineage.

La ejecución se realiza aplicando una función sobre una lista de tareas, que incluye:
    - El nombre de la vista.
    - La tabla de escritura (destino).
    - La query que indica las tablas de lectura.
"""

# COMMAND ----------

from src.project import task_init

# Inicialización del entorno y configuración general
spark, dbutils, conf, docs = task_init()

# Configuración global de variables (definición de vistas RLS)
cliente_unificado_rls_view_name = conf.silver.tables.maestro_cliente_rls
cliente_entrega_rls_view_name = (
    conf.operations.tables.maestro_clientes_visitas_entrega_rls
)

# COMMAND ----------


def crear_vista(view_full_name: str, view_docs_name: str, query_body: str) -> None:
    """
    Crea o reemplaza una vista permanente en Databricks utilizando DDL.

    Parámetros:
        view_full_name (str): Nombre completo de la vista (tabla de escritura).
        view_docs_name (str): Nombre de la documentación asociada a la vista.
        query_body (str): Consulta SQL que define la vista (tabla(s) de lectura).

    Se construye una plantilla SQL que incorpora los metadatos y se ejecuta mediante spark.sql(),
    lo que crea una vista permanente en el catálogo.
    """
    view_ddl_template = f"CREATE OR REPLACE VIEW {{view_full_name}} {{view_description}} AS ({query_body})"
    ddl_con_metadata = docs.apply_databricks_view_metadata(
        view_ddl_template=view_ddl_template,
        view_full_name=view_full_name,
        view_docs_name=view_docs_name,
    )
    spark.sql(ddl_con_metadata)


# COMMAND ----------

# =============================================================================
# Definición de las tareas para creación de vistas permanentes
# =============================================================================
tareas_vistas = [
    # Sección: Fin de Día
    {
        "nombre_vista": "fin_de_dia",
        "view_full": conf.operations.tables.fin_de_dia,
        "view_docs": conf.commercial.tables.fin_de_dia,
        "query": f"SELECT * FROM commercial_prd.herramientas_de_negocio_public.fin_de_dia",
    },
    {
        "nombre_vista": "fin_de_dia_rls",
        "view_full": conf.operations.tables.fin_de_dia_rls,
        "view_docs": conf.commercial.tables.fin_de_dia_rls,
        "query": f"""
            WITH rutas AS (
                SELECT DISTINCT ruta_id
                FROM {cliente_unificado_rls_view_name}
            )
            SELECT src.*
            FROM operations_prd.entrega_public.fin_de_dia src
            INNER JOIN rutas ruta ON src.ruta_id = ruta.ruta_id
        """.strip(),
    },
    # Sección: Fin de Día Entrega
    {
        "nombre_vista": "fin_de_dia_entrega",
        "view_full": conf.operations.tables.fin_de_dia_entrega,
        "view_docs": conf.commercial.tables.fin_de_dia_entrega,
        "query": f"SELECT * FROM commercial_prd.herramientas_de_negocio_public.fin_de_dia_entrega",
    },
    {
        "nombre_vista": "fin_de_dia_entrega_rls",
        "view_full": conf.operations.tables.fin_de_dia_entrega_rls,
        "view_docs": conf.commercial.tables.fin_de_dia_entrega_rls,
        "query": f"""
            WITH rutas AS (
                SELECT DISTINCT ruta_entrega_id
                FROM {cliente_entrega_rls_view_name}
            )
            SELECT src.*
            FROM operations_prd.entrega_public.fin_de_dia_entrega src
            INNER JOIN rutas ruta ON src.ruta_entrega_id = ruta.ruta_entrega_id
        """.strip(),
    },
    # Sección: Inicio de Día y Sincronizaciones
    {
        "nombre_vista": "inicio_dia_y_sincronizaciones",
        "view_full": conf.operations.tables.inicio_dia_y_sincronizaciones,
        "view_docs": conf.commercial.tables.inicio_dia_y_sincronizaciones,
        "query": f"SELECT * FROM commercial_prd.herramientas_de_negocio_public.inicio_dia_y_sincronizaciones",
    },
    {
        "nombre_vista": "inicio_dia_y_sincronizaciones_rls",
        "view_full": conf.operations.tables.inicio_dia_y_sincronizaciones_rls,
        "view_docs": conf.commercial.tables.inicio_dia_y_sincronizaciones_rls,
        "query": f"""
            WITH rutas AS (
                SELECT DISTINCT ruta_entrega_id AS ruta_id, 'D' AS tipo_evento_cd
                FROM {cliente_entrega_rls_view_name}
                UNION ALL
                SELECT DISTINCT ruta_id, 'E' AS tipo_evento_cd
                FROM {cliente_unificado_rls_view_name}
            )
            SELECT src.*
            FROM operations_prd.entrega_public.inicio_dia_y_sincronizaciones src
            INNER JOIN rutas ruta ON src.ruta_id = ruta.ruta_id
                AND LEFT(src.tipo_evento_cd, 1) = ruta.tipo_evento_cd
        """.strip(),
    },
    # Sección: Fin de Verificacion Entrega
    {
        "nombre_vista": "fin_de_verificacion",
        "view_full": conf.operations.tables.fin_de_verificacion,
        "view_docs": conf.commercial.tables.fin_de_verificacion,
        "query": f"SELECT * FROM commercial_prd.herramientas_de_negocio_public.fin_de_verificacion",
    },
    {
        "nombre_vista": "fin_de_verificacion_rls",
        "view_full": conf.operations.tables.fin_de_verificacion_rls,
        "view_docs": conf.commercial.tables.fin_de_verificacion_rls,
        "query": f"""
            WITH rutas AS (
                SELECT DISTINCT ruta_entrega_id
                FROM {cliente_entrega_rls_view_name}
            )
            SELECT src.*
            FROM  operations_prd.entrega_public.fin_de_verificacion src
            INNER JOIN rutas ruta ON src.ruta_id = ruta.ruta_entrega_id
        """.strip(),
    },
]

# COMMAND ----------


def procesar_tarea(tarea: dict) -> str:
    """
    Procesa una tarea (definida en un diccionario) para crear una vista permanente.

    Imprime información sobre la operación y retorna un mensaje con el resultado.
    """
    print("-------------------------------------------------")
    print("Ejecutando creación de vista:", tarea["nombre_vista"])
    print("Tabla de escritura (destino):", tarea["view_full"])
    print("Query (tabla(s) de lectura):", tarea["query"])

    try:
        crear_vista(
            view_full_name=tarea["view_full"],
            view_docs_name=tarea["view_docs"],
            query_body=tarea["query"],
        )
        return f">> La vista {tarea['nombre_vista']} se escribió permanentemente en {tarea['view_full']}"
    except Exception as error:
        return f">> ERROR al escribir la vista {tarea['nombre_vista']} en {tarea['view_full']}: {error}"


# Utilizando un enfoque funcional con map para procesar cada tarea
resultados = list(map(procesar_tarea, tareas_vistas))

# Imprime los resultados de cada tarea
for resultado in resultados:
    print(resultado)

print("-------------------------------------------------")
print("Proceso ETL completado.")
