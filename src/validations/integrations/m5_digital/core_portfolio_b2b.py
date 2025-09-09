import logging
import pyspark.sql.functions as F

from omegaconf import OmegaConf as oc
from pyspark.sql import DataFrame
from typing import Tuple

from pycolines.catalogs import ConfigCatalog

from qapybara.validators import semaphore
from qapybara.validators.base import (
    STATUS_OK,
    STATUS_WARNING,
    STATUS_ERROR,
)
from src.utils.qapybara import quarantine_handling

@semaphore.yellow(quarantine_handling, always=True)
def duplicates(df:DataFrame, *args, **kwargs):
    
    # additional validation parameters
    # should be located at
    # omegaconf conf.yml
    conf = ConfigCatalog()
    primary_keys = oc.to_container(
        conf.etl.portfolio_suggested.primary_keys.core_portfolio_b2b,
        resolve=True,
    )
    countries = oc.to_container(
        conf.countries,
        resolve=True
    ).keys()
    
    # default status values
    returnable_status_cd = STATUS_OK
    returnable_status_txt = f"Found no duplicated registers."

    duplicates_count = df.groupby(subset=primary_keys).count()

    for country in countries:
        if duplicates_count.filter(f"pais_cd = '{country}' and `count` > 1").count()>0:
            returnable_status_cd = STATUS_WARNING
            returnable_status_txt = f"Found duplicated registers for country {country}"

    clean_df = df.join(
        duplicates_count.filter("count=1").drop("count"),
        on=primary_keys,
        how="inner",
    )

    quarantine_df = df.join(
        duplicates_count.filter("count=1").drop("count"),
        on=primary_keys,
        how="left_anti",
    )

    return (
        returnable_status_cd,
        returnable_status_txt,
        clean_df,
        quarantine_df,
    )