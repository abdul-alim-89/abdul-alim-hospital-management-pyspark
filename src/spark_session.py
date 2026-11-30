
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark_session(
    app_name="HMS-Analytics",
    master="local[4]",
    shuffle_partitions=None,
    driver_memory=None,
    conf=None,
    enable_delta=False,
    packages=None,
):
    builder = SparkSession.builder.appName(app_name)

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

    # PostgreSQL JDBC or other external packages
    if packages:
        builder = builder.config(
            "spark.jars.packages",
            packages,
        )

    # Delta Lake configuration
    if enable_delta:
        builder = (
            builder
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension",
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

        builder = configure_spark_with_delta_pip(builder)

    for key, value in (conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark
