
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def print_data_quality_report(df: DataFrame) -> None:
    """
    Print null counts and duplicate counts before cleaning.
    """
    print("\n========== DATA QUALITY REPORT ==========")
    print(f"Total rows: {df.count()}")

    print("\nNull counts:")
    for column in df.columns:
        null_count = df.filter(F.col(column).isNull()).count()
        print(f"{column}: {null_count}")

    if "id" in df.columns:
        duplicate_ids = (
            df.groupBy("id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        print(f"\nDuplicate appointment IDs: {duplicate_ids}")

    print("=========================================\n")


def clean_appointments(df: DataFrame) -> DataFrame:
    """
    Clean appointment data using Spark built-in functions.

    Decisions:
    - Drop rows missing required fields.
    - Standardize status values.
    - Keep missing fees as null and flag them.
    - Keep optional fields such as note and appointment_time nullable.
    - Deduplicate appointments using appointment ID.
    - Keep the latest record using updated_at and created_at.
    """

    # 1. Standardize status
    df = df.withColumn(
        "status",
        F.when(
            F.col("status").isNull() | (F.trim(F.col("status")) == ""),
            F.lit("UNKNOWN")
        ).otherwise(F.upper(F.trim(F.col("status"))))
    )

    # 2. Standardize created_by
    df = df.withColumn(
        "created_by",
        F.when(
            F.col("created_by").isNull() | (F.trim(F.col("created_by")) == ""),
            F.lit("UNKNOWN")
        ).otherwise(F.trim(F.col("created_by")))
    )

    # 3. Flag missing fees instead of filling with zero
    df = df.withColumn(
        "fees_missing",
        F.col("fees").isNull()
    )

    # 4. Remove records missing required fields
    required_columns = [
        "id",
        "patient_id",
        "doctor_id",
        "appointment_date",
    ]

    df = df.dropna(
        subset=required_columns
    )

    # 5. Deduplicate using appointment primary key
    # Keep latest updated record.
    window_spec = (
        Window
        .partitionBy("id")
        .orderBy(
            F.col("updated_at").desc_nulls_last(),
            F.col("created_at").desc_nulls_last()
        )
    )

    df = (
        df
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    return df


def deduplicate_doctors(df: DataFrame) -> DataFrame:
    """
    Deduplicate doctors using doctor_id as the business key.

    Note:
    The current doctor schema does not contain timestamps.
    Therefore, if duplicate doctor IDs have conflicting details,
    the source data needs a business rule to decide which record
    should be retained.
    """

    return df.dropDuplicates(["doctor_id"])
