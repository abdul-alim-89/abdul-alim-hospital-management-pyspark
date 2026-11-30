
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    TimestampType,
)

from src.streaming.streaming_transformations import (
    clean_appointment_events,
    add_event_watermark,
    aggregate_appointments_by_window,
)

from src.streaming.streaming_monitoring import (
    print_streaming_status,
    print_streaming_progress,
    print_streaming_exception,
)


APPOINTMENT_STREAM_SCHEMA = StructType([
    StructField("id", LongType(), True),
    StructField("doctor_id", LongType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", TimestampType(), True),
])


def read_appointment_stream(
    spark: SparkSession,
    input_path: str,
):
    return (
        spark.readStream
        .format("csv")
        .option("header", True)
        .option("maxFilesPerTrigger", 1)
        .schema(APPOINTMENT_STREAM_SCHEMA)
        .load(input_path)
    )


def start_appointment_stream(
    spark: SparkSession,
    input_path: str,
    checkpoint_path: str,
):
    # 1. Read incoming files
    raw_stream = read_appointment_stream(
        spark,
        input_path,
    )

    # 2. Clean and normalize events
    clean_stream = clean_appointment_events(raw_stream)

    # 3. Apply watermark
    watermarked_stream = add_event_watermark(
        clean_stream,
        delay_threshold="2 minutes",
    )

    # 4. Aggregate appointment events
    aggregated_stream = aggregate_appointments_by_window(
        watermarked_stream,
        window_duration="1 minute",
    )

    # 5. Start streaming query
    query = (
        aggregated_stream.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 100)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="5 seconds")
        .start()
    )

    return query


def monitor_appointment_stream(query):
    print_streaming_status(query)
    print_streaming_progress(query)
    print_streaming_exception(query)
