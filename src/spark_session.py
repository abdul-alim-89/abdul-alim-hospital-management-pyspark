
from pyspark.sql import SparkSession


def get_spark_session(
    app_name="HMS-Analytics",
    master="local[4]",
    shuffle_partitions=None,
    driver_memory=None,
    conf=None,
):
    builder = SparkSession.builder.appName(app_name)

    # Set master only when explicitly provided.
    # master=None allows spark-submit configuration to take effect.
    if master is not None:
        builder = builder.master(master)

    if shuffle_partitions is not None:
        builder = builder.config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions),
        )

    if driver_memory is not None:
        builder = builder.config(
            "spark.driver.memory",
            driver_memory,
        )

    for key, value in (conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark
