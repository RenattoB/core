import pyspark.sql.functions as F

from pyspark.sql import DataFrame

from qapybara.logging.databricks import logger
# from qapybara.validators import semaphore
from qapybara.validators.base import (
    STATUS_OK,
    STATUS_WARNING,
    STATUS_ERROR,
)

from src.utils.pandas import vertical_str_repr as pd_vertical_str_repr


# @semaphore.green(always=True)
def counts_per_country(
    df: DataFrame,
    country_col: str,
    min_count_val: int,
    country_list: list[str],
    extra_counts: dict[str,dict[str,any]],
    *args,
    **kwargs
):
    """
    extra_counts struct is expected as following:
    {
        "route_id":{
            "distinct":True/False,
            "min_count_val: 100,
        }
    }
    """

    for k,v in extra_counts.items():
        extra_counts[k]["_alias"] = f"{k}_{'distinct' if v.get('distinct') else 'count'}"
        extra_counts[k]["_agg"] =  (
            F.count_distinct if v.get('distinct') else F.count
        )(k).alias(f"{extra_counts[k]['_alias']}_val")
        extra_counts[k]["_min"] =  (
            ~F.expr(f"`{extra_counts[k]['_alias']}_val` > {v.get('min_count_val',0)}")
        ).alias(f"{extra_counts[k]['_alias']}_min_rows_error_flag")

    country_counts =(
        df
        .groupby(country_col)
        .agg(
            F.count(F.lit(1)).alias("count"),
            *[
                v["_agg"]
                for v
                in extra_counts.values()
            ]
        )
        .select(
            "*",
            (~F.expr(f"`count` > {min_count_val}")).alias("min_rows_error_flag"),
            *[
                v["_min"]
                for v
                in extra_counts.values()
            ]
        )
    ).toPandas()
    
    # logger.info(country_counts._jdf.showString(20, 20, True)) # country_counts.show()
    logger.info(pd_vertical_str_repr(country_counts))

    returnable_status_cd =  STATUS_OK
    returnable_status_txt = ""
    for country_cd in country_list:
        country_df = country_counts.loc[country_counts[country_col] == country_cd]
        if country_df.shape[0]==0: # no rows
            returnable_status_cd = STATUS_ERROR
            returnable_status_txt = "\n".join([
                returnable_status_txt,
                f"Country {country_cd} has zero rows in this table."
            ])
        elif country_df.loc[country_df.min_rows_error_flag].shape[0]>0:
            if returnable_status_txt != STATUS_ERROR:
                returnable_status_cd = STATUS_WARNING
            returnable_status_txt = "\n".join([
                returnable_status_txt,
                f"Country {country_cd} has "
                f"{country_df['count'].to_string(index=False)} rows in this table."
            ])
    
    return (
        returnable_status_cd, # nothing to do here,
        returnable_status_txt,
        None,
        None,
    )