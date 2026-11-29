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

<<<<<<< Updated upstream

=======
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
>>>>>>> Stashed changes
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

        # print("\n--- Appointment Schema ---")
        # appointments_df.printSchema()

        # print("\n--- Derived Columns ---")

        transformed_df = derive_appointment_columns(
            appointments_df
        )

        # transformed_df.show(10, truncate=False)

        print("\n--- High Value Appointments ---")

        high_value_df = get_high_value_appointments(
            transformed_df
        )

        high_value_df.show(10, truncate=False)

        print("\n--- Doctors with the Most Confirmed Appointments and Their Revenue ---")

<<<<<<< Updated upstream
        get_most_valid = get_doctor_performance(appointment_df=appointments_df , doctor_df=doctor_df)
        get_most_valid.show(10)
=======
        print("\n========== HMS PERFORMANCE EXPLAIN ==========")

        explain_hms_pipelines(
            appointment_df=transformed_df,
            doctor_df=doctor_df,
        )

>>>>>>> Stashed changes

    finally:
        spark.stop()


if __name__ == "__main__":
    main()