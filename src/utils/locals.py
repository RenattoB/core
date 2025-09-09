from itertools import chain

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pycolines.core.utils.catalogs import get_current_conf


def infer_country(df: DataFrame, infer_col: str) -> DataFrame:
    """
    Infers the country code from the column `infer_col` and returns
    the dataframe with a new column `pais_cd`

    params:
    -------
        df: DataFrame to use as reference
        infer_col: Column to use when infering the country
    """
    conf = get_current_conf()

    map_expr = F.create_map([
        F.lit(x) 
        for x 
        in chain(*[
            (v['alias'],k) 
            for k,v 
            in conf.countries.items()
        ])
    ])

    return df.select("*", map_expr[F.substring(F.col(infer_col), 1, 1)].alias("pais_cd"))
