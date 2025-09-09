"""Helper functions for MongoDB CDC."""
import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from pycoritas.connectors.mongo_db import (
    delete_df_from_mongo,
    read_df_from_mongo,
    write_df_to_mongo,
)


def hash_col(df: DataFrame):
    """Exclude complex type columns from hash column."""
    exclude_from_hash = ["array"]
    cols = sorted(
        [
            c
            for c in df.columns
            if df.schema[c].dataType.typeName() not in exclude_from_hash
        ]
    )
    print(f"Hashing columns: {cols}")

    result = df.withColumn("hash", F.sha2(F.concat_ws("||", *cols), 256))
    return result


def unfold_id_col(df: DataFrame, col_name: str):
    """Explode a struct column."""
    cols = [c for c in df.columns if c != col_name]
    result = df.select(F.col(f"{col_name}.*"), *cols)

    return result


def fold_id_col(df: DataFrame, fold_cols: list[str]):
    """Create a struct column based on other columns."""
    cols = [c for c in df.columns if c not in fold_cols]
    result = df.select(F.struct(fold_cols).alias("_id"), *cols)

    return result


def get_id_cols(df: DataFrame):
    """Get columns from a struct field."""
    json = df.schema["_id"].dataType.jsonValue()["fields"]
    cols = [c["name"] for c in json]

    return cols


def add_hash_col(df: DataFrame):
    """Add a new column with a hash representation of the record."""
    # handle struct type ids
    if df.schema["_id"].dataType.typeName() == "struct":
        fold_cols = get_id_cols(df)

        df = unfold_id_col(df, "_id")
        df_hash = hash_col(df)

        return fold_id_col(df_hash, fold_cols)

    return hash_col(df)


def historical_load(df: DataFrame, db: str, db_uri: str, coll_hash: str, coll_raw: str):
    """Full dump (from mongo core) into a mongo app collection."""
    print("\n\n1) INSERT FULL HISTORICAL LOAD")
    # add hash column
    df = add_hash_col(df)

    # create hash collection
    print("\nSaving hash collection...")
    hash_df = df.select(
        "_id",
        "hash",
        F.current_timestamp().alias("lastCheckDate"),
        F.current_timestamp().alias("updateDate"),
    )
    write_df_to_mongo(hash_df, "append", db, coll_hash, db_uri)

    # create raw collection
    print("\nSaving raw collection...")
    df = df.drop("updateDate", "hash")
    write_df_to_mongo(df, "append", db, coll_raw, db_uri)


def insert_records(
    core_coll: DataFrame,
    app_hash_coll: DataFrame,
    db: str,
    db_uri: str,
    coll_hash: str,
    coll_raw: str,
):
    """Insert new records into mongo app collection."""
    print("\n\n3) INSERT NEW RECORDS")
    # add hash column
    core_coll = add_hash_col(core_coll)

    # get all ids not present in the hash collection
    new_ids = core_coll.join(
        app_hash_coll, core_coll._id == app_hash_coll._id, "left_anti"
    )

    if not new_ids.isEmpty():
        print("New records found...")

        # save new raw records
        print("\nSaving raw collection...")
        new_ids_final = new_ids.drop("updateDate", "hash")
        write_df_to_mongo(new_ids_final, "append", db, coll_raw, db_uri)

        # save new hashes
        print("\nSaving hash collection...")
        new_ids_hash = new_ids.select(
            "_id",
            "hash",
            F.current_timestamp().alias("lastCheckDate"),
            F.current_timestamp().alias("updateDate"),
        )

        write_df_to_mongo(new_ids_hash, "append", db, coll_hash, db_uri)
    else:
        print("No new records found...")


def update_records(
    core_coll: DataFrame,
    app_hash_coll: DataFrame,
    db: str,
    db_uri: str,
    coll_hash: str,
    coll_raw: str,
):
    """Update existing records in mongo app collections."""
    print("\n\n2) UPDATE EXISTING RECORDS")
    # add hash column
    core_coll = add_hash_col(core_coll)

    # get all ids that have a match in the hash collection
    upd_ids = (
        core_coll.join(app_hash_coll, core_coll._id == app_hash_coll._id, "inner")
        .filter(core_coll.hash != app_hash_coll.hash)
        .drop(app_hash_coll._id)
        .drop(app_hash_coll.hash)
        .drop(app_hash_coll.updateDate)
        .drop(app_hash_coll.lastCheckDate)
    )

    if not upd_ids.isEmpty():
        print("Updated records found...")

        # save updated raw records
        print("\nSaving raw collection...")
        upd_ids_final = upd_ids.drop("updateDate", "hash")
        write_df_to_mongo(upd_ids_final, "append", db, coll_raw, db_uri)

        # save updated hashes
        print("\nSaving hash collection...")
        upd_ids_hash = upd_ids.select(
            "_id",
            "hash",
            F.current_timestamp().alias("lastCheckDate"),
            F.current_timestamp().alias("updateDate"),
        )

        write_df_to_mongo(upd_ids_hash, "append", db, coll_hash, db_uri)
    else:
        print("No updated records found, increasing lastCheckDate...")

        # update lastCheckDate for all docs
        app_hash_coll_checked = app_hash_coll.withColumn(
            "lastCheckDate", F.current_timestamp()
        )
        write_df_to_mongo(app_hash_coll_checked, "append", db, coll_hash, db_uri)


def delete_records(
    core_coll: DataFrame,
    db: str,
    db_uri: str,
    coll_hash: str,
    coll_raw: str,
):
    """Delete records in mongo app collections based on mongo core."""
    print("\n\n1) DELETE RECORDS")

    # delete records from hash/raw collections
    print("Deleting hash collection...")
    hash_df = read_df_from_mongo(db, coll_hash, db_uri)
    purge_collection(hash_df, core_coll, ["_id"], db, coll_hash, db_uri)

    print("Deleting raw collection...")
    raw_df = read_df_from_mongo(db, coll_raw, db_uri)
    purge_collection(raw_df, core_coll, ["_id"], db, coll_raw, db_uri)


def purge_collection(
    old_df: DataFrame,
    new_df: DataFrame,
    id_cols: list[str],
    db: str,
    collection: str,
    db_uri: str,
    join_mode: str = "left_anti"
):
    """Purge old documents that are not present in the latest ingestion (new_df)."""
    # skip if there's no records in target collection
    if old_df.count() > 0:
        # check for manually/random generated _id
        if "_id" in new_df.columns:
            new_df = new_df.select("_id", *id_cols)
        else:
            new_df = new_df.select(*id_cols)

        ids_to_delete = old_df.select("_id", *id_cols).join(
            new_df, id_cols, join_mode
        )

        if ids_to_delete.count() > 0:
            delete_df_from_mongo(ids_to_delete, "_id", db, collection, db_uri)
        else:
            print("Nothing to delete...")
    else:
        print("Nothing to delete...")


def run_cdc(
    core_db: str,
    core_coll: str,
    core_uri: str,
    app_db: str,
    app_hash_coll: str,
    app_raw_coll: str,
    app_uri: str,
):
    """Execute CDC process for a given collection (from mongo to mongo)."""
    # read mongo-core collection
    core_df = read_df_from_mongo(core_db, core_coll, core_uri).drop("updateDate")

    # read mongo-app hash collection
    app_hash_df = read_df_from_mongo(app_db, app_hash_coll, app_uri)

    # check if hash collecttion from mongo-app is empty
    if app_hash_df.isEmpty():
        # initial historical load in case it is empty
        historical_load(core_df, app_db, app_uri, app_hash_coll, app_raw_coll)
    else:
        # delete records not present in mongo-core (data-master)
        delete_records(core_df, app_db, app_uri, app_hash_coll, app_raw_coll)

        # check for updated records
        update_records(
            core_df, app_hash_df, app_db, app_uri, app_hash_coll, app_raw_coll
        )

        # check for new records
        insert_records(
            core_df, app_hash_df, app_db, app_uri, app_hash_coll, app_raw_coll
        )
