
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def fee_category_python(fees):
    """
    Python function used by the UDF implementation.
    """
    if fees is None:
        return "UNKNOWN"
    elif fees <= 0:
        return "INVALID"
    elif fees < 500:
        return "LOW"
    elif fees < 1000:
        return "MEDIUM"
    else:
        return "HIGH"


# Convert Python function into a Spark UDF
fee_category_udf = F.udf(
    fee_category_python,
    StringType()
)


def add_fee_category_builtin(df: DataFrame) -> DataFrame:
    """
    Derive fee_category using Spark built-in functions.
    """

    return df.withColumn(
        "fee_category",
        F.when(F.col("fees").isNull(), "UNKNOWN")
        .when(F.col("fees") <= 0, "INVALID")
        .when(F.col("fees") < 500, "LOW")
        .when(F.col("fees") < 1000, "MEDIUM")
        .otherwise("HIGH")
    )


def add_fee_category_udf(df: DataFrame) -> DataFrame:
    """
    Derive fee_category using a Python UDF.
    """

    return df.withColumn(
        "fee_category",
        fee_category_udf(F.col("fees"))
    )


def compare_builtin_vs_udf(df: DataFrame) -> None:
    """
    Compare execution time and verify that both implementations
    produce identical results.
    """

    print("\n========== BUILT-IN VS UDF COMPARISON ==========")

    # Built-in implementation
    builtin_df = add_fee_category_builtin(df)

    start_time = time.perf_counter()
    builtin_count = builtin_df.count()
    builtin_time = time.perf_counter() - start_time

    # Python UDF implementation
    udf_df = add_fee_category_udf(df)

    start_time = time.perf_counter()
    udf_count = udf_df.count()
    udf_time = time.perf_counter() - start_time

    # Verify output equality
    builtin_result = builtin_df.select("id", "fee_category")
    udf_result = udf_df.select("id", "fee_category")

    differences = (
        builtin_result
        .exceptAll(udf_result)
        .unionByName(
            udf_result.exceptAll(builtin_result)
        )
        .count()
    )

    print(f"Built-in row count: {builtin_count}")
    print(f"UDF row count: {udf_count}")

    print(f"Built-in execution time: {builtin_time:.4f} seconds")
    print(f"UDF execution time: {udf_time:.4f} seconds")

    print(f"Output differences: {differences}")

    if differences == 0:
        print("SUCCESS: Both implementations produce identical results.")
    else:
        print("WARNING: The implementations produce different results.")

    print("================================================\n")
