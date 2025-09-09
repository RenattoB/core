import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

from typing import List


def apply_rolling_features(
    df: DataFrame, 
    column_name: str, 
    periods: List[int], 
    group_by_col: List[str], 
    date_col: str,
    aggregation: str = "sum",
    suffix: str = "d",
) -> DataFrame:
    """
    Applies rolling window aggregations to a specified column of a DataFrame based on given periods.
    
    Parameters:
        df (DataFrame): The DataFrame to which the rolling features will be applied.
        column_name (str): The name of the column on which to calculate the rolling features.
        periods (List[int]): List of periods (in days) over which to calculate the rolling.
        group_by_col (List[str]): List of column names to partition the data.
        date_col (str): The column name used to order the data within each partition.
        aggregation (str, optional): Type of aggregation to perform. Defaults 'sum'.
        suffix (str, optional): Suffix to append to the new column names. Defaults to 'd'.
    
    Returns:
        DataFrame: A DataFrame with new columns for each rolling period and aggregation type.
    """
    aggregation_functions = {
        "sum": F.sum,
        "avg": F.avg,
        "min": F.min,
        "max": F.max,
        "stddev": F.stddev,
        "count": F.count
    }
    
    for period in periods:
        window_spec = Window.partitionBy(group_by_col).orderBy(date_col).rowsBetween(-period, -1)
        new_column_name = f"{column_name.replace('_val', '')}_u{period}{suffix}_{aggregation}_val"
        df = df.withColumn(new_column_name, aggregation_functions[aggregation](F.col(column_name)).over(window_spec))

    return df


def create_rolling_features(
    df: DataFrame, 
    feature_to_rolling: List[str], 
    operation_of_aggregations: List[str], 
    days: List[int],
    extend_columns: List[str],
    group_by_col: str, 
    date_col: str, 
    suffix: str = "d",
    select_new_features: bool = True,
) -> DataFrame:
    """
    Generates rolling features for specified columns in a DataFrame.

    Parameters:
    - df (DataFrame): The input DataFrame.
    - feature_to_rolling (list[str]): List of feature columns to apply rolling operations on.
    - operation_of_aggregations (list[str]): List of aggregation operations (e.g., 'mean', 'sum').
    - days (List[int]): List of time windows (in days) to calculate the rolling features.
    - extend_columns (List[str]): List of additional columns to include in the final DataFrame.
    - group_by_col (str): Column name to group by when applying rolling operations.
    - date_col (str): Column name representing the date, used for sorting and grouping.
    - suffix (str, optional): Suffix to append to new feature column names indicating the rolling period. Default is "d".
    - select_new_features (bool, optional): Features to validate the results. Default is True.

    Returns:
    - DataFrame: The DataFrame with the original and newly generated rolling features.
    """

    for feature in feature_to_rolling:
        for operation in operation_of_aggregations:
            df = apply_rolling_features(df, feature, days, group_by_col, date_col, operation, suffix)
    
    df = df.fillna(0)
    
    if select_new_features:
        selected_columns = [col for col in df.columns if any(f'{day}' in col for day in days)]
        selected_columns.extend(extend_columns)
        df = df.select(*selected_columns)

    return df