
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_appointment_events(events: DataFrame) -> DataFrame:
    """
    Validate and normalize incoming appointment events.
    """

    return (
        events
        .filter(
            F.col("id").isNotNull()
            & F.col("doctor_id").isNotNull()
            & F.col("status").isNotNull()
            & F.col("created_at").isNotNull()
        )
        .select(
            F.col("id").alias("appointment_id"),
            F.col("doctor_id"),
            F.upper(F.trim(F.col("status"))).alias("status"),
            F.col("created_at").alias("event_time"),
        )
    )


def add_event_watermark(
    events: DataFrame,
    delay_threshold: str = "2 minutes",
) -> DataFrame:
    """
    Add event-time watermark for late-arriving events.
    """

    return events.withWatermark(
        "event_time",
        delay_threshold,
    )


def aggregate_appointments_by_window(
    events: DataFrame,
    window_duration: str = "1 minute",
) -> DataFrame:
    """
    Aggregate appointment counts by event-time window and status.
    """

    return (
        events
        .groupBy(
            F.window("event_time", window_duration),
            F.col("status"),
        )
        .agg(
            F.count("*").alias("appointment_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("status"),
            F.col("appointment_count"),
        )
    )
