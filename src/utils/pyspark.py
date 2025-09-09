import pyspark.sql.functions as F

from pyspark.sql import DataFrame

def array_or_null(
    col: str,
):
    return F.expr(f"""
        CASE
        WHEN size({col})>0 THEN {col}
        ELSE null
        END
    """).alias(col)

def unfold_col(
        df: DataFrame, 
        col_name: str
):
    """Explode a struct column."""
    cols = [c for c in df.columns if c != col_name]
    result = df.select(F.col(f"{col_name}.*"), *cols)

    return result


def select_distinct(
    df: DataFrame,
    *cols: str
):
    return df.select(*cols).distinct()
