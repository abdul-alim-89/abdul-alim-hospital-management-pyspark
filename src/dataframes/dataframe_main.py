from src.spark_session import get_spark_session

from src.schemas.appointment_schema import APPOINTMENT_SCHEMA
from src.schemas.doctor_schema import DOCTOR_SCHEMA

from src.dataframes.appointment_transformations import (
    derive_appointment_columns
)

from src.dataframes.appointment_analytics import (
    get_high_value_appointments
)
from src.dataframes.doctor_analytics import get_doctor_performance

from src.dataframes.doctor_analytics_sql import (
    register_hms_views,
    get_doctor_performance_sql,
    get_department_performance_sql
)


def main():
    spark = get_spark_session()

    try:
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

        # Existing transformation
        transformed_df = derive_appointment_columns(
            appointments_df
        )

        print("\n--- High Value Appointments ---")

        high_value_df = get_high_value_appointments(
            transformed_df
        )

        high_value_df.show(10, truncate=False)

        # Existing DataFrame API analytics
        print("\n--- DataFrame API Doctor Performance ---")

        dataframe_result = get_doctor_performance(
            appointment_df=appointments_df,
            doctor_df=doctor_df
        )

        dataframe_result.show(10, truncate=False)

        # Register datasets as SQL views
        register_hms_views(
            appointments_df=appointments_df,
            doctor_df=doctor_df
        )

        # SQL rewrite of existing DataFrame aggregation
        print("\n--- SQL Doctor Performance ---")

        sql_result = get_doctor_performance_sql(spark)

        sql_result.show(10, truncate=False)

        # Analyst-style SQL query
        print("\n--- Department Performance SQL ---")

        department_result = get_department_performance_sql(spark)

        department_result.show(10, truncate=False)

        # Compare results
        print("\n--- Result Comparison ---")

        dataframe_minus_sql = (
            dataframe_result.exceptAll(sql_result)
        )

        sql_minus_dataframe = (
            sql_result.exceptAll(dataframe_result)
        )

        if (
            dataframe_minus_sql.count() == 0
            and sql_minus_dataframe.count() == 0
        ):
            print("PASS: DataFrame and SQL results match exactly.")
        else:
            print("FAIL: DataFrame and SQL results differ.")

        # Compare execution plans
        print("\n--- DataFrame API Execution Plan ---")

        dataframe_result.explain(mode="formatted")

        print("\n--- SQL Execution Plan ---")

        sql_result.explain(mode="formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
