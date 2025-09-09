import pyspark.sql.functions as F
from pyspark.sql import DataFrame


def pseudo_describe(df: DataFrame) -> None:
    """
    Prints the percentage of null values per each column on the dataframe

    params:
    -------
        df: DataFrame to be described
    """
    df.select(
        [
            (
                F.count(F.when(F.isnan(c) | F.col(c).isNull(), c)) / F.count(F.lit(1))
            ).alias(c)
            for c in df.columns
        ]
    ).show()
