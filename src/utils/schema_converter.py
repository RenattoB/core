import json
import tempfile
import pyspark.sql.functions as F
import pyspark.sql.types as T
 
from omegaconf import OmegaConf as oc
from src.utils.databricks import notebook_init
 
 
dummy_field_name = "dummy"
struct_field_name = "deserialized_value"

spark, _, conf, _ = notebook_init()
a = "" # any schema with df.schema.json()
 
topic_name = "pre-order-history"
schema_json_str = spark.createDataFrame(
    [],
    schema=T.StructType([
        T.StructField(dummy_field_name, T.StringType())
    ]),
).withColumn(
    struct_field_name,
    F.from_json(
        F.lit(None),
        a
    )
).schema.json()
 
schema_dict = [x for x in json.loads(schema_json_str)["fields"] if x["name"] == struct_field_name][0]["type"]["fields"]
 
with tempfile.NamedTemporaryFile() as fp:
    oc.save(config=oc.create(schema_dict), f=fp.name)
    with open(fp.name) as f:
        print(f.read())
