#!pip install git+https://${GITHUB_TOKEN}@github.com/pycolines.git@v0.4
import json
import os
import sys
from omegaconf import OmegaConf
from pathlib import Path
from typing import Optional, Tuple
from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession
from IPython import get_ipython

import pyspark.sql.types as T
from typing import Union, Optional
from omegaconf import OmegaConf as oc
from pycolines.catalogs import ConfigCatalog, DocsCatalog
from pycolines.catalogs.utils import catalog_init
from pycolines.cli import ArgsStringParser
from pycolines.databricks.notebook import notebook_setup
from pycolines.databricks.utils import get_spark, get_dbutils

from src.utils.ms_teams import send_notification

ENV_OS_KEY = "ENV"
ENV_PARAMS_KEY = "env"
ENV_DEFAULT_VALUE = "dev"

STORAGE_ACCOUNT_NAME = "dls0dat0data0lake0prd" if ENV_DEFAULT_VALUE == "prd" else "dls0dat0data0lake0prd"

DEFAULT_CLI_PARAMS = lambda: {
    "env": os.environ.get(ENV_OS_KEY, ENV_DEFAULT_VALUE),
    "country_cd": "gt",
}

project_path = Path(__file__).parent.parent.parent
print(f"Setting up project PycolinesCatalogs from root path: {project_path}")
print(os.listdir(project_path))


def get_script_job_info():
    """Parse task parameters."""
    conf = get_current_conf()

    args = {
        "JOB_ID": conf.job_id,
        "RUN_ID": conf.parent_run_id,
        "JOB_NAME": conf.workflow_name,
    }

    return args


def get_notebook_job_info(dbutils):
    """Load job run info for databricks notebook."""
    dbutils = get_dbutils()
    job_run_info = json.loads(
        dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()
    )

    args = {
        "JOB_ID": str(job_run_info["tags"]["jobId"]),
        "RUN_ID": str(job_run_info["tags"]["runId"]),
        "JOB_NAME": str(job_run_info["tags"]["jobName"]),
    }

    return args


def get_job_info(
    job_type: Optional[str] = "script",
) -> dict[str, str]:
    if job_type == "script":
        return get_script_job_info()
    elif job_type == "notebook":
        return get_notebook_job_info(get_dbutils())
    else:
        raise NotImplementedError(
            "To retrieve databricks job info, job_type should be either script or notebook."
        )


def notebook_notification_setup(
    notification_fail: str,
    dbutils: DBUtils,
):
    """Setup databricks notebook notification."""

    def exception_handler(self, etype, evalue, tb, tb_offset=None):
        # custom exception handling for capullo
        send_notification(
            notification_fail, get_notebook_job_info(dbutils), str(evalue)
        )
        # standard IPython's printout
        self.showtraceback((etype, evalue, tb), tb_offset=tb_offset)

    # get_ipython().set_custom_exc(
    #     (Exception,), exception_handler
    # )  # register your handler


def script_notification_setup(
    notification_fail: str,
):
    def exception_handler(etype, evalue, tb):
        send_notification(notification_fail, get_job_info(), str(evalue))
        print("Value: {}".format(etype))

    sys.__excepthook__ = exception_handler


def env_setup(
    job_params: dict[str, str],
):
    """
    Injects environment value if sent
    through notebook/script params
    """

    if ENV_PARAMS_KEY in job_params:
        # sets env to cli_params/cli_default_params value
        os.environ[ENV_OS_KEY] = job_params[ENV_PARAMS_KEY]
    elif ENV_OS_KEY in os.environ:
        # updates job_params with os.environ env value
        job_params[ENV_PARAMS_KEY] = os.environ[ENV_OS_KEY]
    else:
        raise Exception(
            "Environment set neither in os.environ, cli_params nor cli_default_params."
        )


def notebook_init(
    notification_fail: Optional[str] = None,
    docs_remote: Optional[str] = None,
) -> Tuple[SparkSession, DBUtils, ConfigCatalog, DocsCatalog]:
    """
    Function to set up capullo databricks notebooks.
    Will handle:
    -sparkSession init
    -dbutils init
    -ConfigCatalog
    -Failure notification setup.
    -DocsCatalog

    And return
    -initialized SparkSession
    -initialized DButils
    -ConfigCatalog
    -DocsCatalog
    """

    ## pycolines catalogs params
    config_catalog_params = {
        "parent_path": f"{project_path}/conf",
        "params_pattern": "**/*",
    }

    docs_catalog_params = {
        "parent_path": f"{project_path}/docs",
        "remote": docs_remote
        if docs_remote
        else "git@github.com:data-docs.git",
    }

    ## widget cli-like string input parsing
    default_cli_widget = "params"

    spark, dbutils, conf, docs = notebook_setup(
        config_catalog_params=config_catalog_params,
        docs_catalog_params=docs_catalog_params,
        default_cli_widget=default_cli_widget,
        default_cli_params=DEFAULT_CLI_PARAMS(),
        after_params_parsing_hook=env_setup,
    )

    notebook_notification_setup(
        notification_fail if notification_fail else conf.notification.fail,
        dbutils,
    )

    return spark, dbutils, conf, docs


def script_params_setup():
    args_string_input = " ".join(sys.argv[1:])
    args_string_parser = ArgsStringParser(args_string_input)
    return args_string_parser.retrieve_params()


def script_init(
    notification_fail: Optional[str] = None,
    docs_remote: Optional[str] = None,
) -> Tuple[SparkSession, DBUtils, ConfigCatalog, DocsCatalog]:
    ## pycolines catalogs params
    config_catalog_params = {
        "parent_path": f"{project_path}/conf",
        "params_pattern": "./**/*",
    }

    docs_catalog_params = {
        "parent_path": f"{project_path}/docs",
        "remote": docs_remote
        if docs_remote
        else "git@github.com:data-docs.git",
    }

    spark = get_spark()
    dbutils = get_dbutils()

    job_params = OmegaConf.merge(
        DEFAULT_CLI_PARAMS(),
        script_params_setup(),
    )

    env_setup(job_params)

    conf = catalog_init(
        catalog_class=ConfigCatalog,
        **config_catalog_params,
    )()
    docs = catalog_init(
        catalog_class=DocsCatalog,
        **docs_catalog_params,
    )()

    conf.params = OmegaConf.merge(
        conf.params,
        job_params,
    )  # integrating job_params into conf object

    script_notification_setup(
        notification_fail if notification_fail else conf.notification.fail,
    )

    return spark, dbutils, conf, docs


def get_current_conf() -> ConfigCatalog:
    """Gets current ConfigCatalog instance"""

    # return [obj for obj in gc.get_objects() if isinstance(obj, ConfigCatalog)][0]
    return ConfigCatalog()  # Singleton class since v0.4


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
    conf = get_current_conf()
    curr_workspace_path = os.getcwd()

    curr_path = Path(
        dbutils.notebook.entry_point.getDbutils()
        .notebook()
        .getContext()
        .notebookPath()
        .get()
    )
    base_file_name = curr_path.stem
    layer_name = curr_path.parent.stem

    # databricks reads notebooks without file extension
    country_path = os.path.join(
        Path(curr_workspace_path).parent.parent,
        f"{conf.country_cd}/{layer_name}/{transformation_type}/{base_file_name}",
    )

    multi_region_table_name = sep.join([table_name, conf.country_cd])
    if os.path.exists(country_path):
        # adding suffix 'pre' to avoid table name collisions
        multi_region_table_name = sep.join([multi_region_table_name, "pre"])

    return multi_region_table_name

def get_schema_from_conf(root_path: str, path: str) -> Union[T.StructType, str]:
    schema_dict = oc.select(
        get_current_conf().params,
        f"databricks.schema.{root_path}.{path}".replace("-", "_"),
        default=None,
    )
    if schema_dict:
        return T.StructType.fromJson(
            {
                "fields": oc.to_container(schema_dict, resolve=True),
                "type": "struct",
            }
        )
    return None