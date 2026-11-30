from pyspark.sql import SparkSession
import random
from pyspark.sql.types import StructField, StructType, IntegerType, StringType
from pyspark.sql.functions import col, concat, lit, sum, split

spark = (
    SparkSession.builder
    .appName("DataSkewSalting")
    .master("local[4]")
    .getOrCreate()
)

n = 1000
salt_factor = 3

data = []

for i in range(n):
    key = random.choice("ABC") 
    value= random.randint(1, 100)

    data.append((i, key, value))

schema = StructType([
    StructField("index", IntegerType(), False),
    StructField("key", StringType(), False),
    StructField("value", IntegerType(), False)
])

df = spark.createDataFrame(data, schema)
# df.show()
salt_df = df.withColumn(
    "salt",
    col("index") % salt_factor

)

salt_df = salt_df.withColumn(
    "salted_key",
    concat(
        col("key"),
        lit("_"),
        col("salt")
    )
)
agg_df = salt_df.groupBy("salted_key").agg(sum("value").alias("total"))
# agg_df.show()

original_key_df = agg_df.withColumn(
    "original_key",
    split(col("salted_key"), "_").getItem(0)
)

result_df = (
    original_key_df
    .groupBy("original_key")
    .agg(sum("total").alias("final_total"))
    .orderBy("original_key")
)
print("Salted:")
agg_df.orderBy("salted_key").show()

print("Final:")
result_df.show()

spark.stop()