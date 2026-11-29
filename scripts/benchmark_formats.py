from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import functions as F

from src.spark_session import get_spark_session
from src.schemas.appointment_schema import APPOINTMENT_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = PROJECT_ROOT / "data" / "module_parquet"

CSV_PATH = DATA_ROOT / "raw_csv"
JSON_PATH = DATA_ROOT / "raw_json"
PARQUET_PATH = DATA_ROOT / "parquet"
PARTITIONED_PATH = DATA_ROOT / "partitioned_parquet"

# Same selective query is executed against every format.
def appointment_query(df):
    return (
        df.filter(F.col("status") == "CONFIRMED")
        .select("appointment_date", "doctor_id", "fees")
        .groupBy("appointment_date", "doctor_id")
        .agg(
            F.count("*").alias("appointment_count"),
            F.sum("fees").alias("total_fees"),
        )
        .orderBy("appointment_date", "doctor_id")
    )


def folder_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def format_size(size_bytes: int) -> str:
    return f"{size_bytes / (1024 * 1024):.3f} MB"


def measure_query(df, runs: int = 3):
    # First run warms up Spark/JVM and filesystem metadata; report later runs.
    durations = []
    final_rows = None

    for run_number in range(runs + 1):
        started = perf_counter()
        final_rows = appointment_query(df).collect()
        elapsed = perf_counter() - started

        if run_number > 0:
            durations.append(elapsed)

    return final_rows, durations, median(durations)


def read_datasets(spark):
    missing = [str(path) for path in (CSV_PATH, JSON_PATH) if not path.exists()]
    if missing:
        raise FileNotFoundError(
            "Generated datasets are missing. Run first:\n"
            "python -m scripts.generate_format_datasets\nMissing:\n"
            + "\n".join(missing)
        )

    csv_df = (
        spark.read.option("header", True)
        .schema(APPOINTMENT_SCHEMA)
        .csv(str(CSV_PATH))
    )
    json_df = spark.read.schema(APPOINTMENT_SCHEMA).json(str(JSON_PATH))
    return csv_df, json_df


def main():
    spark = get_spark_session()

    try:
        csv_df, json_df = read_datasets(spark)

        # Convert the same source records into columnar Parquet.
        (
            csv_df.write
            .mode("overwrite")
            .parquet(str(PARQUET_PATH))
        )
        parquet_df = spark.read.parquet(str(PARQUET_PATH))

        datasets = {
            "CSV": (csv_df, CSV_PATH),
            "JSON": (json_df, JSON_PATH),
            "Parquet": (parquet_df, PARQUET_PATH),
        }

        print("\n========== FILE SIZE COMPARISON ==========")
        sizes = {}
        for name, (_, path) in datasets.items():
            sizes[name] = folder_size_bytes(path)
            print(f"{name:8}: {format_size(sizes[name])} ({sizes[name]:,} bytes)")

        if sizes["CSV"] > 0:
            reduction = (1 - sizes["Parquet"] / sizes["CSV"]) * 100
            print(f"Parquet size change vs CSV: {reduction:.2f}% smaller (negative means larger)")

        print("\n========== SAME QUERY PERFORMANCE ==========")
        query_results = {}
        for name, (df, _) in datasets.items():
            rows, durations, typical_time = measure_query(df)
            query_results[name] = rows
            print(f"{name:8}: median {typical_time:.4f}s; measured runs = "
                  + ", ".join(f"{value:.4f}s" for value in durations))

        if query_results["CSV"] == query_results["JSON"] == query_results["Parquet"]:
            print("PASS: CSV, JSON and Parquet returned identical query results.")
        else:
            print("FAIL: Query results differ between formats.")

        print("\n========== PARTITION DESIGN: STATUS ==========")
        status_stats = (
            csv_df.groupBy("status")
            .count()
            .orderBy(F.col("count").desc_nulls_last())
        )
        status_stats.show(truncate=False)

        distinct_status_count = csv_df.select("status").distinct().count()
        print(f"Distinct status values (including NULL if present): {distinct_status_count}")

        # Status is a categorical, relatively low-cardinality field and is
        # useful for queries that filter by appointment status.
        (
            csv_df.write
            .mode("overwrite")
            .partitionBy("status")
            .parquet(str(PARTITIONED_PATH))
        )

        partitioned_df = spark.read.parquet(str(PARTITIONED_PATH))
        partitioned_rows, partitioned_durations, partitioned_median = measure_query(
            partitioned_df
        )

        print("\n========== PARTITIONED PARQUET ==========")
        print(f"Partitioned Parquet size: {format_size(folder_size_bytes(PARTITIONED_PATH))}")
        print(f"Query median: {partitioned_median:.4f}s")
        print(f"Partition folders: {[p.name for p in sorted(PARTITIONED_PATH.iterdir()) if p.is_dir()]}")

        if partitioned_rows == query_results["CSV"]:
            print("PASS: Partitioned Parquet returned identical query results.")
        else:
            print("FAIL: Partitioned Parquet results differ.")

        print("\n========== PARQUET COLUMN/ PARTITION PRUNING PLAN ==========")
        appointment_query(partitioned_df).explain(mode="formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()