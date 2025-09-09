from qapybara.adapters.pyspark import PysparkAdapter
from qapybara.utils.module import retrieve_module
from omegaconf import OmegaConf as oc

from src.utils.databricks import get_current_conf
from functools import partial
from src.utils.dls import resolve_full_table_path, resolve_agnostic_table_name

VALIDATIONS_ROOT = "src.validations"

qa_pyspark_adapter = PysparkAdapter(VALIDATIONS_ROOT)


def validation_modules_retrieval(
    validations_root: str,
    full_table_name: str,
):
    """
    Project specific module importing
    logic. Currently supports both
    core and country-wise validations
    detection.
    """
    conf = get_current_conf()
    agnostic_table_name = resolve_agnostic_table_name(full_table_name)
    agnostic_module_path = f"{validations_root}.{agnostic_table_name}"

    validation_modules = []
    # country-specific table module
    if (
        agnostic_module_path[-2:].upper()
        in oc.to_container(conf.countries, resolve=True).keys()
    ):
        country_validation_module = retrieve_module(agnostic_module_path)
        if country_validation_module:
            validation_modules.append(country_validation_module)
        agnostic_module_path = agnostic_module_path[:-2]

    # generic table module
    validation_module = retrieve_module(agnostic_module_path)
    if validation_module:
        validation_modules.append(validation_module)

    return validation_modules

validation = partial(
    qa_pyspark_adapter.validation,
    validation_modules_retrieval=validation_modules_retrieval,
)

quarantine_handling = partial(
    PysparkAdapter.quarantine_handling,
    uri_table_func=resolve_full_table_path,
)