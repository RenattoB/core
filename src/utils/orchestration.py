import os
from pathlib import Path

from pycolines.catalogs import ConfigCatalog
from pycolines.databricks.utils import get_dbutils, get_spark


def resolve_multi_region_obj_name(
    table_name: str,
    sep: str = "_",
    transformation_type: str = "post",
) -> str:
    """
    Resolved obj name for multi-region support.
    e.g.

    for specific country,
    f"{sep}{conf.country_cd}"
    will be appended to current obj_name.

    if core task has post transformation
    f"{sep}_pre"
    will be appended to current obj_name
    """
    dbutils = get_dbutils()
    conf = ConfigCatalog()
    curr_workspace_path = os.getcwd()

    curr_path = Path(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
    base_file_name = curr_path.stem
    layer_name = curr_path.parent.stem

    # databricks reads notebooks without file extension
    country_path = os.path.join(
        Path(curr_workspace_path).parent.parent,
        f"{conf.country_cd}/{layer_name}/{transformation_type}/{base_file_name}",
    )

    multi_region_table_name = table_name

    multi_region_table_name = sep.join([multi_region_table_name, conf.country_cd])

    if os.path.exists(country_path) and table_name.split(".")[-1] == base_file_name:
        # adding suffix 'pre' to avoid table name collisions
        multi_region_table_name = sep.join([multi_region_table_name, "pre"])

    return multi_region_table_name