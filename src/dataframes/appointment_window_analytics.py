
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def get_top_doctors_per_department(
    appointment_df: DataFrame,
    doctor_df: DataFrame,
    top_n: int = 3,
) -> DataFrame:
    """
    Find the top N doctors in each department based on
    confirmed appointment count.

    DENSE_RANK:
    Doctors with equal appointment counts receive the same rank.
    The next rank is not skipped.
    """

    doctor_details = doctor_df.select(
        "doctor_id",
        "department_id",
        F.concat_ws(
            " ",
            "first_name",
            "last_name"
        ).alias("doctor_name"),
    )

    doctor_appointments = (
        appointment_df
        .filter(F.col("status") == "CONFIRMED")
        .join(doctor_details, on="doctor_id", how="inner")
        .filter(F.col("department_id").isNotNull())
    )

    doctor_stats = (
        doctor_appointments
        .groupBy(
            "department_id",
            "doctor_id",
            "doctor_name",
        )
        .agg(
            F.count("*").alias("total_appointments"),
            F.sum("confirmed_revenue").alias("total_revenue"),
        )
    )

    ranking_window = (
        Window
        .partitionBy("department_id")
        .orderBy(F.col("total_appointments").desc())
    )

    return (
        doctor_stats
        .withColumn(
            "department_rank",
            F.dense_rank().over(ranking_window)
        )
        .filter(F.col("department_rank") <= top_n)
        .orderBy(
            "department_id",
            "department_rank",
            "doctor_id",
        )
    )


def get_doctor_running_revenue(
    appointment_df: DataFrame,
) -> DataFrame:
    """
    Calculate each doctor's cumulative confirmed revenue
    date by date.

    First aggregate revenue per doctor per appointment date.
    Then calculate the running total using an explicit frame.
    """

    daily_revenue = (
        appointment_df
        .filter(F.col("status") == "CONFIRMED")
        .groupBy(
            "doctor_id",
            "appointment_date",
        )
        .agg(
            F.sum("confirmed_revenue").alias("daily_revenue")
        )
    )

    running_window = (
        Window
        .partitionBy("doctor_id")
        .orderBy("appointment_date")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow,
        )
    )

    return (
        daily_revenue
        .withColumn(
            "running_revenue",
            F.sum("daily_revenue").over(running_window)
        )
        .orderBy("doctor_id", "appointment_date")
    )

