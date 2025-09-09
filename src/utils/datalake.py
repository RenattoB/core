import importlib
import time

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, DataFrameWriter
from delta.tables import DeltaTable
from pycolines.databricks.utils import get_spark
from pycolines.meta.partial_call import PartialCall

def DataFrameWriterPlaceholder():
    """
    Function serving as class factory for
    PartialCall using DataFrameWriter as
    internal class_
    """
    return PartialCall(DataFrameWriter)


def run_vacuum(delta_path: str, retention_days: int):
    """
    Executes the VACUUM operation on a Delta table to remove old files not 
    referenced by the current table version, based on the specified retention period.

    Parameters:
    delta_path (str): The path to the Delta table on which to perform the VACUUM operation.
    retention_days (int): The number of days to retain old data. Files older than this period will be removed.
    
    """

    spark = get_spark()
    start_time = time.time()
    try:
        print("Executing vacuum: ")

        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        delta_table = DeltaTable.forPath(spark, delta_path)

        print(f"Path: {delta_path}")
        print(f"Retention: {retention_days} days")

        delta_table.vacuum(retention_days * 24)
        end_time = time.time()
        duration_minutes = (end_time - start_time) / 60

        vacuum_summary = (
            delta_table.history(4).filter(F.col("operation") == "VACUUM START")
            .orderBy(F.col("timestamp").desc())
            .limit(1)
            .select(
                "operationMetrics.numFilesToDelete", 
                "operationMetrics.sizeOfDataToDelete"
            )
            .collect()
        )

        for row in vacuum_summary:
            num_deleted_files = row["numFilesToDelete"]
            size_freed = row["sizeOfDataToDelete"]
            print(f"Number of deleted files: {num_deleted_files}")
            print(f"Total size freed: {int(size_freed) / (1024 * 1024):.2f} MB")
        
        print(f"Vacuum completed in {duration_minutes:.2f} minutes")

    except Exception as e:
        print(f"Error during vacuum execution: {str(e)}")   

def write_to_datalake(
    df: DataFrame,
    writer_placeholder: PartialCall = None,
    full_table_name: str = None,
    full_table_path: str = None,
    retention_days: int = None,
):
    """
    Wrapper for datalake writes
    which connects any table to
    its data quality counterpart
    """
    # data quality interface
    if importlib.util.find_spec("qapybara") is not None:
        print("qapybara module installed")
        if full_table_name:
            from src.utils.qapybara import validation
            df = validation(
                df,
                full_table_name
            )

    # missing docs application
    # through reflection

    # setup DataFrameWriter object
    if writer_placeholder:
        df_writer = writer_placeholder(
            df=df,
        )
    else:
        df_writer = df.write

    # write dataframe
    if full_table_name and full_table_path:
        # it's a table
        (df_writer.option("path", full_table_path).saveAsTable(full_table_name))
    elif full_table_name:
        # it's an managed unity table
        (df_writer.saveAsTable(full_table_name))
    elif full_table_path:
        # it's a datalake file
        (df_writer.option("path", full_table_path).save())

    if retention_days is not None:
        run_vacuum(full_table_path, retention_days)
# end quality assurance section