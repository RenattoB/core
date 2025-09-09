try:
    from pycolines.core.utils.catalogs import get_current_conf
except ModuleNotFoundError:
    from src.utils.databricks import get_current_conf

def get_language_column(base_column: str) -> str:
    """
    Obtiene el nombre de la columna del idioma basado en el país configurado en el archivo de configuración. "conf.yml"
    Si el país no está en el configurado, usa la columna base "base_column".
   
    :param base_column: Nombre base de la columna predeterminada (e.g., "material_categoria_txt").
    :return: Nombre completo de la columna del idioma o el nombre de la columna base si el país no está configurado.
    """
    conf = get_current_conf()
    country_cd = conf.country_cd
    language_mapping = conf.country_language_map

    # Verifica si el país tiene un idioma configurado en el mapeo
    language = language_mapping.get(country_cd, None)

    # Si no hay mapeo para el país, usa la columna base predeterminada
    if not language:
        return base_column

    # Genera el nombre dinámico de la columna (base + idioma)
    return f"{base_column.split('_txt')[0]}_{language}_txt"