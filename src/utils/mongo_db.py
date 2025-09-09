"""Helper functions for interact with MongoDB."""

import json
import os
import pymongo
import pyspark.sql.functions as F
import pyspark.sql.types as T

from pprint import pprint
from typing import Union, Optional
from bson.objectid import ObjectId
from omegaconf import OmegaConf as oc
from pymongo import MongoClient, UpdateOne, IndexModel
from pyspark.sql import DataFrame
from src.utils.databricks import get_current_conf, get_spark


def get_schema_from_conf(db: str, collection: str) -> Union[T.StructType, str]:
    db = db.replace("-digital", "") if get_current_conf().env != "prd" else db
    schema_dict = oc.select(
        get_current_conf().params,
        f"mongo.schema.{db}.{collection}".replace("-", "_"),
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


def get_index_from_conf(db: str, collection: str) -> Optional[dict]:
    db = db.replace("-digital", "") if get_current_conf().env != "prd" else db
    mongo_index = oc.select(
        get_current_conf().params,
        f"mongo.index.{db}.{collection}".replace("-", "_"),
        default=None,
    )
    if mongo_index is not None:
        mongo_index = oc.to_container(mongo_index, resolve=True)
    return mongo_index


def read_df_from_mongo(
    db: str,
    collection: str,
    mongo_uri: str = None,
    pipeline: str = None,
    schema: Union[T.StructType, str] = None,
):
    """Reads mongo collection as a spark dataframe."""
    spark = get_spark()

    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
    }
    print("Reading from mongo:")
    print(details)

    options = {
        "spark.mongodb.write.connection.uri": mongo_uri,
        "spark.mongodb.read.connection.uri": mongo_uri,
        "database": db,
        "collection": collection,
        "aggregation.pipeline": pipeline if pipeline else "",
    }

    read_df = spark.read.format("mongodb").options(**options)
    schema = schema if schema else get_schema_from_conf(db, collection)
    print(schema)
    if schema:
        print("Applying custom schema to collection.")
        read_df = read_df.schema(schema)

    return read_df.load()


def local_mongo_to_df(database: str, collection: str, mongo_uri: str = None):
    spark = get_spark()

    client = pymongo.MongoClient(mongo_uri)
    col = client[database][collection]

    docs = col.find({}).sort("create_at", -1)

    return spark.createDataFrame(list(docs))


def write_df_to_mongo(
    df: DataFrame,
    mode: str,
    db: str,
    collection: str,
    mongo_uri: str = None,
    new_ids: str = None,
    convert_json: bool = False,
):
    """Writes a spark dataframe into a mongo collection."""

    if mongo_uri is None:
        mongo_uri = os.environ["MONGO_AD_URI"]

    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "writing_mode": mode,
        "db": db,
        "collection": collection,
        "schema": df.dtypes,
        "record_count": df.count(),
    }

    print("Writing to mongo:")
    pprint(details)

    conf = get_current_conf()

    mongo_index = oc.select(
        conf.params,
        f"mongo.index.{db}.{collection}".replace("-", "_"),
        default=None,
    )

    df.write.mode(mode).format("mongodb").option(
        "spark.mongodb.write.connection.uri", mongo_uri
    ).option("spark.mongodb.read.connection.uri", mongo_uri).option(
        "spark.mongodb.write.maxBatchSize", conf.mongo["max_batch_size"]
    ).option(
        "spark.mongodb.write.operationType", conf.mongo["operation_type"]
    ).option(
        "spark.mongodb.write.idFieldList",
        conf.mongo["default_id"] if new_ids is None else new_ids,
    ).option(
        "database", db
    ).option(
        "collection", collection
    ).option(
        "spark.mongodb.write.convertJson",
        convert_json,
    ).save()

    if mongo_index:
        print(f"Will create index for collection {db}.{collection} .")
        create_index(
            mongo_index,
            db,
            collection,
            mongo_uri,
        )


def write_df_to_mongo_optimized(
    df: DataFrame,
    mode: str,
    db: str,
    collection: str,
    mongo_uri: str = None,
    new_ids: str = None,
    convert_json: bool = False,
    drop_index: bool = False,
    max_batch_size: str = None,
):
    """Writes a spark dataframe into a mongo collection."""

    if mongo_uri is None:
        mongo_uri = os.environ["MONGO_AD_URI"]

    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "writing_mode": mode,
        "db": db,
        "collection": collection,
        "schema": df.dtypes,
        "record_count": df.count(),
    }

    print("Writing to mongo:")
    pprint(details)

    mongo_index = get_index_from_conf(db, collection)

    if drop_index and mongo_index:
        delete_indexes(db, collection, mongo_uri)
    elif drop_index:
        print(
            "Indexes cannot be dropped because no indexes are defined for this collection in conf.params.index."
        )

    conf = get_current_conf()

    options = {
        "database": db,
        "collection": collection,
        "spark.mongodb.write.connection.uri": mongo_uri,
        "spark.mongodb.read.connection.uri": mongo_uri,
        "spark.mongodb.write.maxBatchSize": (
            conf.mongo["max_batch_size"] if max_batch_size is None else max_batch_size
        ),
        "spark.mongodb.write.operationType": conf.mongo["operation_type"],
        "spark.mongodb.write.idFieldList": (
            conf.mongo["default_id"] if new_ids is None else new_ids
        ),
        "spark.mongodb.write.convertJson": convert_json,
        "spark.mongodb.write.ordered": False,
    }

    df.write.mode(mode).format("mongodb").options(**options).save()

    if drop_index and mongo_index:
        print(f"Will create index for collection {db}.{collection} .")
        create_index(
            mongo_index,
            db,
            collection,
            mongo_uri,
        )


def delete_indexes(db: str, collection: str, mongo_uri: str):

    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
    }
    print("Indexes of collection to be droped:")
    print(details)

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]

    print(f"Indexes pre drop {list(coll.list_indexes())}")
    coll.drop_indexes()
    print(f"Indexes post drop {list(coll.list_indexes())}")


def read_coll_from_mongo(
    db: str,
    collection: str,
    mongo_uri: str,
):
    """Retrieves a collection from MongoDB."""
    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
    }
    print("Reading from mongo:")
    print(details)

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]

    return coll


def delete_df_from_mongo(
    df: DataFrame,
    id_col: str,
    db: str,
    collection: str,
    mongo_uri: str,
):
    """Deletes spark dataframe records from a MongoDB collection."""
    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
        "record_count": df.count(),
    }
    print("Deleting from mongo:")
    pprint(details)

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]

    # collect ids as a list
    delete_df = (
        df.select(F.col(id_col))
        .agg(F.collect_list(id_col).alias(id_col))
        .toJSON()
        .collect()
    )
    ids_to_delete = json.loads(delete_df[0])["_id"]

    # in case of a Mongo generated _id, wrap the str in an ObjectID
    ids_to_delete = [
        ObjectId(_id) if ObjectId.is_valid(_id) else _id for _id in ids_to_delete
    ]
    # split into 10k batches to avoid Mongo exception DocumentTooLarge
    results = []

    batch_size = 10000
    while ids_to_delete:
        batch, ids_to_delete = ids_to_delete[:batch_size], ids_to_delete[batch_size:]

        # delete all docs with matching _id
        result = coll.delete_many({"_id": {"$in": batch}})
        results.append(result)

    return results


def delete_df_from_mongo_optimized(
    df: DataFrame,
    id_col: str,
    db: str,
    collection: str,
    mongo_uri: str,
):
    """Deletes spark dataframe records from a MongoDB collection."""
    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
        "record_count": df.count(),
    }
    print("Deleting from mongo:")
    pprint(details)

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]

    # collect ids as a list
    ids_to_delete = df.select(F.collect_list(id_col)).first()[0]

    # in case of a Mongo generated _id, wrap the str in an ObjectID
    ids_to_delete = [
        ObjectId(_id) if ObjectId.is_valid(_id) else _id for _id in ids_to_delete
    ]
    # split into 10k batches to avoid Mongo exception DocumentTooLarge
    results = []

    batch_size = 10000
    while ids_to_delete:
        batch, ids_to_delete = ids_to_delete[:batch_size], ids_to_delete[batch_size:]

        # delete all docs with matching _id
        result = coll.delete_many({"_id": {"$in": batch}})
        results.append(result)

    return results


def delete_many_collection(
    query: dict,
    db: str,
    collection: str,
    mongo_uri: str,
):
    """
    Helper function to delete many documents
    from a MongoDB collection based on a query
    """
    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]
    d = coll.delete_many(query)
    print(d.deleted_count, " documents deleted !!")


def update_collection(
    df: DataFrame,
    database: str,
    collection_name: str,
    mongo_uri: str,
    update_values: [],
):
    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": database,
        "collection": collection_name,
        "record_count": df.count(),
    }
    print("Update from mongo: ")
    pprint(details)


    client = MongoClient(mongo_uri)
    db = client[database]
    collection = db[collection_name]
    result = collection.bulk_write(update_values)
    client.close()


    return result.modified_count


def find_one(
    query: dict,
    db: str,
    collection: str,
    mongo_uri: str = None,
):
    if mongo_uri is None:
        mongo_uri = os.environ["MONGO_APP_URI"]

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]
    d = coll.find_one(query)
    return d


def update_one(
    query: dict,
    new_values: dict,
    db: str,
    collection: str,
    mongo_uri: str = None,
):
    if mongo_uri is None:
        mongo_uri = os.environ["MONGO_APP_URI"]

    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]
    d = coll.update_one(query, new_values)
    print(d.modified_count, " documents updated !!")


def update_df_in_mongo(
    df: DataFrame,
    id_col: str,
    db: str,
    collection: str,
    mongo_uri: str,
):
    details = {
        "uri": mongo_uri.split("@")[1].split("/")[0],
        "db": db,
        "collection": collection,
        "record_count": df.count(),
    }
    print("Updating in MongoDB:")
    pprint(details)
    mongo = MongoClient(mongo_uri)
    db = mongo[db]
    coll = db[collection]
    rows = df.collect()
    json_objects = [row.asDict() for row in rows]
    bulk_updates = []
    for json_obj in json_objects:
        doc_id = json_obj[id_col]
        update_data = json_obj.copy()
        update_data.pop(id_col)
        update_op = {"$set": update_data}
        update_op = UpdateOne({"_id": ObjectId(doc_id)}, {"$set": update_data})
        bulk_updates.append(update_op)
    coll.bulk_write(bulk_updates)


def create_index(index: dict, db: str, collection: str, mongo_uri: str):
    """
    Creates mongo index
    """

    index_list = []
    for ind_type, ind_struct in index.items():
        if ind_type == "simple":
            # When using simple indexes we care about them being created individually
            # we use a list comprehension for the sole pourpose of adding each individual
            # element without a for loop each time
            [
                index_list.append(IndexModel([simp_ind]))
                for simp_ind in ind_struct.items()
            ]
        if ind_type == "compound":

            # in this cases, the indexes are saved individually with a given name
            # and we want to be able to iterate over them. For this reason a for loop
            # is required (a list comprehension would increase the complexity)
            for comp_name, comp_ind in ind_struct.items():
                index_list.append(IndexModel(comp_ind.items(), name=comp_name))

    with MongoClient(mongo_uri) as mongo:
        db = mongo[db]
        coll = db[collection]
        coll.create_indexes(index_list)
        print(f"Created indexes for collection {db}.{collection}:")
        pprint(index)
    return
