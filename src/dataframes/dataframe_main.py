
from src.spark_session import get_spark_session

from src.schemas.appointment_schema import APPOINTMENT_SCHEMA
from src.schemas.doctor_schema import DOCTOR_SCHEMA

from src.dataframes.appointment_data_cleaning import (
    print_data_quality_report,
    clean_appointments,
    deduplicate_doctors,
)

from src.dataframes.udf_comparison import (
    compare_builtin_vs_udf,
)

from src.dataframes.appointment_transformations import (
    derive_appointment_columns,
)

from src.dataframes.appointment_analytics import (
    get_high_value_appointments,
)

from src.dataframes.pipeline_execution_analysis import (
    analyze_top_doctors_pipeline,
)

from src.dataframes.doctor_analytics import (
    get_doctor_performance,
)

from src.dataframes.doctor_analytics_sql import (
    register_hms_views,
    get_doctor_performance_sql,
    get_department_performance_sql,
)
from src.dataframes.appointment_window_analytics import (
    get_top_doctors_per_department,
    get_doctor_running_revenue
)

from src.dataframes.doctor_analytics_sql import (
    register_hms_views,
    get_doctor_performance_sql,
    get_department_performance_sql,
)
from src.dataframes.appointment_window_analytics import (
    get_top_doctors_per_department,
    get_doctor_running_revenue
)
from src.dataframes.performance_explain import explain_hms_pipelines

def main():
    spark = get_spark_session()

    try:
        # --------------------------------------------------
        # STEP 1: READ RAW DATA
        # --------------------------------------------------

        appointments_df = (
            spark.read
            .option("header", True)
            .schema(APPOINTMENT_SCHEMA)
            .csv("data/raw/appointments.csv")
        )

        doctor_df = (
            spark.read
            .option("header", True)
            .schema(DOCTOR_SCHEMA)
            .csv("data/raw/doctors.csv")
        )

        # --------------------------------------------------
        # STEP 2: INSPECT RAW DATA
        # --------------------------------------------------

        # print("\n========== RAW APPOINTMENT DATA ==========")
        # print_data_quality_report(appointments_df)

        # print("\n========== RAW DOCTOR DATA ==========")
        # print_data_quality_report(doctor_df)

        # --------------------------------------------------
        # STEP 3: CLEAN APPOINTMENT DATA
        # --------------------------------------------------

        print("\n========== CLEANING APPOINTMENTS ==========")

        appointments_df = clean_appointments(appointments_df)

        # --------------------------------------------------
        # STEP 4: DEDUPLICATE DOCTOR DATA
        # --------------------------------------------------

        print("\n========== DEDUPLICATING DOCTORS ==========")

        doctor_df = deduplicate_doctors(doctor_df)

        # --------------------------------------------------
        # STEP 5: INSPECT CLEANED DATA
        # --------------------------------------------------

        print("\n========== CLEANED APPOINTMENT DATA ==========")
        print_data_quality_report(appointments_df)

        print("\n========== CLEANED DOCTOR DATA ==========")
        print_data_quality_report(doctor_df)

        # --------------------------------------------------
        # STEP 6: BUILT-IN VS PYTHON UDF COMPARISON
        # --------------------------------------------------

        print("\n========== BUILT-IN VS UDF ==========")

        compare_builtin_vs_udf(appointments_df)

        # --------------------------------------------------
        # STEP 7: DERIVE APPOINTMENT COLUMNS
        # --------------------------------------------------

        transformed_df = derive_appointment_columns(
            appointments_df
        )

        # --------------------------------------------------
        # STEP 8: HIGH VALUE APPOINTMENTS
        # --------------------------------------------------

        print("\n--- High Value Appointments ---")

        high_value_df = get_high_value_appointments(
            transformed_df
        )

        high_value_df.show(10, truncate=False)

        # --------------------------------------------------
        # STEP 9: DATAFRAME API DOCTOR PERFORMANCE
        # --------------------------------------------------

        print("\n--- DataFrame API Doctor Performance ---")

        dataframe_result = get_doctor_performance(
            appointment_df=transformed_df,
            doctor_df=doctor_df,
        )

        dataframe_result.show(10, truncate=False)

        # --------------------------------------------------
        # STEP 10: REGISTER SQL VIEWS
        # --------------------------------------------------

        register_hms_views(
            appointments_df=transformed_df,
            doctor_df=doctor_df,
        )

        # --------------------------------------------------
        # STEP 11: SQL DOCTOR PERFORMANCE
        # --------------------------------------------------

        print("\n--- SQL Doctor Performance ---")

        sql_result = get_doctor_performance_sql(spark)

        sql_result.show(10, truncate=False)

        # --------------------------------------------------
        # STEP 12: DEPARTMENT PERFORMANCE
        # --------------------------------------------------

        print("\n--- Department Performance SQL ---")

        department_result = get_department_performance_sql(spark)

        department_result.show(10, truncate=False)

        # --------------------------------------------------
        # STEP 13: COMPARE DATAFRAME API VS SQL
        # --------------------------------------------------

        print("\n--- DataFrame API vs SQL Comparison ---")

        dataframe_minus_sql = dataframe_result.exceptAll(
            sql_result
        )

        sql_minus_dataframe = sql_result.exceptAll(
            dataframe_result
        )

        if (
            dataframe_minus_sql.count() == 0
            and sql_minus_dataframe.count() == 0
        ):
            print("PASS: DataFrame and SQL results match exactly.")
        else:
            print("FAIL: DataFrame and SQL results differ.")

        # --------------------------------------------------
        # STEP 14: EXECUTION PLANS
        # --------------------------------------------------

        print("\n--- DataFrame API Execution Plan ---")

        dataframe_result.explain(mode="formatted")

        print("\n--- SQL Execution Plan ---")

        sql_result.explain(mode="formatted")


        print("\n--- Top 3 Doctors Per Department ---")

        top_doctors_df = get_top_doctors_per_department(
            appointment_df=transformed_df,
            doctor_df=doctor_df,
            top_n=3,
        )

        top_doctors_df.show(50, truncate=False)

        # --------------------------------------------------
        # STEP 14: DOCTOR RUNNING REVENUE
        # --------------------------------------------------

        print("\n--- Doctor Running Revenue ---")

        running_revenue_df = get_doctor_running_revenue(
            transformed_df
        )

        running_revenue_df.show(50, truncate=False)

        get_most_valid = get_doctor_performance(appointment_df=appointments_df , doctor_df=doctor_df)
        get_most_valid.show(10)

        print("\n========== HMS PERFORMANCE EXPLAIN ==========")

        explain_hms_pipelines(
            appointment_df=transformed_df,
            doctor_df=doctor_df,
        )

        analyze_top_doctors_pipeline(
    appointment_df=transformed_df,
    doctor_df=doctor_df,
    top_n=3,
)


    finally:
        spark.stop()


if __name__ == "__main__":
    main()
