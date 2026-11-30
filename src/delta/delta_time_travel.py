
from delta.tables import DeltaTable
from pathlib import Path

from src.spark_session import get_spark_session


BASE_DIR = Path(__file__).resolve().parents[2]
DELTA_PATH = BASE_DIR / "data/delta/doctor_performance"


def main():
    spark = get_spark_session(
        app_name="HMS-Delta-Time-Travel",
        enable_delta=True,
    )

    try:
        print("\n========== CURRENT DELTA DATA ==========")

        current_df = (
            spark.read
            .format("delta")
            .load(str(DELTA_PATH))
        )

        current_df.show(10, truncate=False)

        print("\n========== DELTA TABLE HISTORY ==========")

        delta_table = DeltaTable.forPath(spark, str(DELTA_PATH))

        delta_table.history().show(truncate=False)

        print("\n========== UPDATE DELTA RECORD ==========")

        # Select one real doctor record for a controlled demonstration.
        first_doctor = (
            current_df
            .select("doctor_id")
            .orderBy("doctor_id")
            .first()
        )

        if first_doctor is None:
            print("No doctor records found. Nothing to update.")
            return

        doctor_id = first_doctor["doctor_id"]

        # Demonstration-only update: increase revenue by 100.
        delta_table.update(
            condition=f"doctor_id = {doctor_id}",
            set={
                "total_revenue": "total_revenue + 100"
            },
        )

        print(f"Updated doctor_id: {doctor_id}")


        print("\n========== DELETE DEMONSTRATION ==========")

        # Demonstration only: delete the selected doctor's current record.
        delta_table.delete(
            condition=f"doctor_id = {doctor_id}"
        )

        print(f"Deleted doctor_id: {doctor_id}")

        print("\n========== DATA AFTER DELETE ==========")

        after_delete_df = (
            spark.read
            .format("delta")
            .load(str(DELTA_PATH))
        )

        after_delete_df.show(10, truncate=False)

        print("\n========== PREVIOUS VERSION BEFORE DELETE ==========")

        before_delete_df = (
            spark.read
            .format("delta")
            .option("versionAsOf", 1)
            .load(str(DELTA_PATH))
        )

        before_delete_df.show(10, truncate=False)


        print("\n========== CURRENT VERSION ==========")

        updated_df = (
            spark.read
            .format("delta")
            .load(str(DELTA_PATH))
        )

        updated_df.show(10, truncate=False)

        print("\n========== PREVIOUS VERSION (VERSION 0) ==========")

        previous_df = (
            spark.read
            .format("delta")
            .option("versionAsOf", 0)
            .load(str(DELTA_PATH))
        )

        previous_df.show(10, truncate=False)

        print("\n========== UPDATED HISTORY ==========")

        delta_table.history().show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
