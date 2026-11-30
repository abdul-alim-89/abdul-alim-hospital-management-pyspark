
from pathlib import Path

from src.spark_session import get_spark_session
from src.streaming.appointment_streaming import (
    start_appointment_stream,
)

from src.streaming.appointment_streaming import (
    start_appointment_stream,
    monitor_appointment_stream,
)
BASE_DIR = Path(__file__).resolve().parent

INPUT_PATH = str(
    BASE_DIR / "data" / "streaming" / "appointments"
)

CHECKPOINT_PATH = str(
    BASE_DIR / "data" / "checkpoints" / "appointment_stream"
)

# INPUT_PATH = str(
#     BASE_DIR / "data" / "streaming" / "watermark_test"
# )

# CHECKPOINT_PATH = str(
#     BASE_DIR / "data" / "checkpoints" / "watermark_test"
# )


def main():
    spark = get_spark_session()

    try:
        print("Starting HMS Appointment Streaming Pipeline...")
        print(f"Input directory: {INPUT_PATH}")
        print(f"Checkpoint directory: {CHECKPOINT_PATH}")

        Path(INPUT_PATH).mkdir(parents=True, exist_ok=True)
        Path(CHECKPOINT_PATH).mkdir(parents=True, exist_ok=True)

        query = start_appointment_stream(
            spark=spark,
            input_path=INPUT_PATH,
            checkpoint_path=CHECKPOINT_PATH,
        )

        print("Streaming pipeline started successfully.")
        print("Waiting for incoming appointment files...")

        monitor_appointment_stream(query)

        query.awaitTermination()

    except KeyboardInterrupt:
        print("Stopping HMS appointment streaming pipeline...")

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()
