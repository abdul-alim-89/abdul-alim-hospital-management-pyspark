
from pyspark.sql import DataFrame
from src.dataframes.doctor_analytics import (
        get_doctor_performance,
    )
from src.dataframes.appointment_window_analytics import (
        get_top_doctors_per_department
    )

def explain_hms_pipelines(
    appointment_df: DataFrame,
    doctor_df: DataFrame,
) -> None:
    """
    Display execution plans for three HMS analytics pipelines.

    Look for Exchange operators in the formatted plans.
    Exchange indicates data redistribution, commonly caused
    by joins, groupBy aggregations, and window partitioning.
    """

    

    # Pipeline 1: Doctor performance
    # Expected shuffle areas:
    # - Join: may require data redistribution depending on join strategy.
    # - groupBy: groups records by doctor.
    # - orderBy: globally sorts the final result.
    print("\n========== PIPELINE 1: DOCTOR PERFORMANCE ==========")

    doctor_performance_df = get_doctor_performance(
        appointment_df,
        doctor_df,
    )

    doctor_performance_df.explain("formatted")

    # Pipeline 2: Top doctors per department
    # Expected shuffle areas:
    # - Join: may redistribute data depending on join strategy.
    # - groupBy: aggregates appointments by department and doctor.
    # - Window partitionBy(department_id): redistributes rows by department.
    # - Window orderBy: sorts doctors inside each department.
    print("\n========== PIPELINE 2: TOP DOCTORS PER DEPARTMENT ==========")

    top_doctors_df = get_top_doctors_per_department(
        appointment_df=appointment_df,
        doctor_df=doctor_df,
        top_n=3,
    )

    top_doctors_df.explain("formatted")
