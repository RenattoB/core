import pyspark.sql.functions as F

from omegaconf import OmegaConf as oc
from pyspark.sql import DataFrame

from pycolines.catalogs import ConfigCatalog

from qapybara.logging.databricks import logger
from qapybara.validators import semaphore
from qapybara.validators.base import (
    STATUS_OK,
    STATUS_WARNING,
    STATUS_ERROR,
)
from src.utils.qapybara import quarantine_handling


@semaphore.red(always=True)
def counts_per_country(df: DataFrame, *args, **kwargs):
    conf = ConfigCatalog()

    country_counts = df.groupby("countryCode").count()
    logger.info(country_counts._jdf.showString(20, 20, True)) # country_counts.show()

    returnable_status_cd =  STATUS_OK
    returnable_status_txt = ""
    for countryCode in oc.to_container(conf.countries,resolve=True).keys():
        if country_counts.filter(f"countryCode = '{countryCode}' and `count` > 0").count()==0:
            returnable_status_cd = STATUS_ERROR
            returnable_status_txt = "\n".join([
                returnable_status_txt,
                f"Country {countryCode} has zero rows in this table."
            ])
    
    return (
        returnable_status_cd, # nothing to do here,
        returnable_status_txt,
        None,
        None,
    )

@semaphore.yellow(quarantine_handling=quarantine_handling,always=True)
def bonificaciones(df: DataFrame, *args, **kwargs):
    """Data quality checks for client-bonus collections (data-master)."""
    df = df.withColumn(
        "passed",
        (F.col("clientId").isNotNull())
        & (F.col("routeId").isNotNull())
        & (F.col("skuSale").isNotNull())
        & (F.col("minimum").isNotNull())
        & (F.col("minimum") > 0)
        & (F.col("maximum").isNotNull())
        & (F.col("maximum") > 0)
        & (F.col("split").isNotNull())
        & (F.col("split") > 0)
        & (F.col("unitMeasure").isNotNull())
        & (F.col("bonus").isNotNull())
        & (F.col("bonusUnitMeasure").isNotNull())
        & (F.col("sku").isNotNull())
        & (F.col("skuGroup").isNotNull())
    )

    # mandatory to return clean df if we meant to use this validation
    # as a persistent filter to our dataset
    clean_df = df.filter(F.col("passed"))

    # mandatory quarantine_df if we meant to use this validation
    # to detect outliers and bad registers
    quarantine_df = df.filter(~F.col("passed"))

    # custom status logic, per business definition
    clean_count = clean_df.count()
    quarantine_count = quarantine_df.count()
    status_cd = STATUS_OK
    status_txt = f"Found {clean_count} clean records and {quarantine_count} quarantine records."
    # if clean_count == 0:
    #     status_cd = STATUS_ERROR
    #     status_txt = "Found no registers in table."
    if quarantine_count > 0:
        status_cd = STATUS_WARNING
        status_txt = "\n".join([
            status_txt,
            f"Found {quarantine_count} registers that do not comply with bonificaciones quality filter."
        ])

    return (
        status_cd,
        status_txt,
        clean_df,
        quarantine_df,
    )