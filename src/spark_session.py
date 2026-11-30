# from pyspark.sql import SparkSession

# def get_spark_session():
#     spark = (SparkSession.builder.
#             appName("HMS-Analytics").
#             master("local[4]").
#             getOrCreate())

#     spark.sparkContext.setLogLevel("ERROR")

#     return spark
from pyspark.sql import SparkSession


def get_spark_session(
    app_name="HMS-Analytics",
    master="local[4]",
    shuffle_partitions=None,
    driver_memory=None,
    conf=None,
):
  
    builder = SparkSession.builder.appName(app_name).master(master)

    if shuffle_partitions is not None:
        builder = builder.config(
            "spark.sql.shuffle.partitions", str(shuffle_partitions)
        )
    if driver_memory is not None:
        builder = builder.config("spark.driver.memory", driver_memory)
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark
