from pathlib import Path

from src.spark_session import get_spark_session
from src.schemas.appointment_schema import APPOINTMENT_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_CSV = PROJECT_ROOT / "data" / "raw" / "appointments.csv"
OUTPUT_ROOT = PROJECT_ROOT / "data" / "module_parquet"
CSV_OUTPUT = OUTPUT_ROOT / "raw_csv"
JSON_OUTPUT = OUTPUT_ROOT / "raw_json"


def main():
    if not SOURCE_CSV.exists():
        raise FileNotFoundError(
            f"Input file not found: {SOURCE_CSV}\n"
            "Expected the existing HMS file at data/raw/appointments.csv."
        )

    spark = get_spark_session()

    try:
        appointments_df = (
            spark.read
            .option("header", True)
            .schema(APPOINTMENT_SCHEMA)
            .csv(str(SOURCE_CSV))
        )

        source_count = appointments_df.count()
        print(f"Source appointment records: {source_count:,}")

        # Produce two realistic interchange formats from the same source data.
        # The original data/raw/appointments.csv is never modified.
        (
            appointments_df.write
            .mode("overwrite")
            .option("header", True)
            .csv(str(CSV_OUTPUT))
        )

        (
            appointments_df.write
            .mode("overwrite")
            .json(str(JSON_OUTPUT))
        )

        print("\nGenerated datasets:")
        print(f"CSV:  {CSV_OUTPUT}")
        print(f"JSON: {JSON_OUTPUT}")
        print("Original raw dataset was not modified.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()