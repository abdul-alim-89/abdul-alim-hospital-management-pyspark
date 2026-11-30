
from pathlib import Path

from src.spark_session import get_spark_session
from src.schemas.appointment_schema import APPOINTMENT_SCHEMA
from src.schemas.doctor_schema import DOCTOR_SCHEMA
from src.dataframes.appointment_data_cleaning import (
    clean_appointments,
    deduplicate_doctors,
)
from src.dataframes.appointment_transformations import (
    derive_appointment_columns,
)
from src.dataframes.doctor_analytics import get_doctor_performance


BASE_DIR = Path(__file__).resolve().parents[2]

APPOINTMENTS_PATH = BASE_DIR / "data/raw/appointments.csv"
DOCTORS_PATH = BASE_DIR / "data/raw/doctors.csv"
DELTA_PATH = BASE_DIR / "data/delta/doctor_performance"


def main():
    spark = get_spark_session(
        app_name="HMS-Doctor-Performance-Delta",
        enable_delta=True,
    )

    try:
        print("\n========== READING HMS DATA ==========")

        appointments_df = (
            spark.read
            .option("header", True)
            .schema(APPOINTMENT_SCHEMA)
            .csv(str(APPOINTMENTS_PATH))
        )

        doctors_df = (
            spark.read
            .option("header", True)
            .schema(DOCTOR_SCHEMA)
            .csv(str(DOCTORS_PATH))
        )

        print("\n========== CLEANING DATA ==========")

        appointments_df = clean_appointments(appointments_df)
        doctors_df = deduplicate_doctors(doctors_df)

        transformed_df = derive_appointment_columns(
            appointments_df
        )

        print("\n========== DOCTOR PERFORMANCE ==========")

        result_df = get_doctor_performance(
            appointment_df=transformed_df,
            doctor_df=doctors_df,
        )

        result_df.show(20, truncate=False)

        print("\n========== WRITING DELTA TABLE ==========")

        (
            result_df.write
            .format("delta")
            .mode("overwrite")
            .save(str(DELTA_PATH))
        )

        print(f"Delta table saved at: {DELTA_PATH}")

        print("\n========== VERIFYING DELTA TABLE ==========")

        saved_df = (
            spark.read
            .format("delta")
            .load(str(DELTA_PATH))
        )

        saved_df.show(20, truncate=False)

        print("Total doctor records:", saved_df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
