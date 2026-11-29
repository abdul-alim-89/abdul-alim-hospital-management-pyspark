
import time

from pyspark.sql import DataFrame


def analyze_top_doctors_pipeline(
    appointment_df: DataFrame,
    doctor_df: DataFrame,
    top_n: int = 3,
) -> None:
    """
    Analyze the most complex HMS pipeline:
    Top doctors per department.

    Measures actual Spark jobs, stages, and tasks,
    then displays Catalyst's query plans.
    """

    from src.dataframes.appointment_window_analytics import (
        get_top_doctors_per_department,
    )

    spark = appointment_df.sparkSession
    sc = spark.sparkContext
    status_tracker = sc.statusTracker()

    print("\n========== HMS PIPELINE EXECUTION ANALYSIS ==========")

    # Build the HMS analytics pipeline.
    result_df = get_top_doctors_per_department(
        appointment_df=appointment_df,
        doctor_df=doctor_df,
        top_n=top_n,
    )

    # Display all query-planning phases.
    print("\n========== CATALYST PLAN: explain(True) ==========")
    result_df.explain(True)

    # Assign a unique job group so we measure only this pipeline.
    job_group_id = f"hms_top_doctors_{time.time_ns()}"

    sc.setJobGroup(
        job_group_id,
        "HMS Top Doctors Per Department",
    )

    start_time = time.perf_counter()

    try:
        # collect() executes the complete pipeline, including
        # the final ordering, and returns the small result set.
        rows = result_df.collect()
    finally:
        execution_time = time.perf_counter() - start_time
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)
    # Get jobs created by this pipeline.
    job_ids = status_tracker.getJobIdsForGroup(job_group_id)

    # Collect unique stage IDs across all jobs.
    stage_ids = set()

    for job_id in job_ids:
        job_info = status_tracker.getJobInfo(job_id)

        if job_info is not None:
            stage_ids.update(job_info.stageIds)

    # Read task counts from each unique stage.
    total_tasks = 0

    print("\n========== STAGE BREAKDOWN ==========")

    for stage_id in sorted(stage_ids):
        stage_info = status_tracker.getStageInfo(stage_id)

        if stage_info is not None:
            task_count = stage_info.numTasks
            total_tasks += task_count

            print(
                f"Stage ID: {stage_id} | "
                f"Tasks: {task_count} | "
                f"Completed: {stage_info.numCompletedTasks} | "
                f"Failed: {stage_info.numFailedTasks}"
            )

    print("\n========== EXECUTION SUMMARY ==========")
    print(f"Jobs created: {len(job_ids)}")
    print(f"Unique stages created: {len(stage_ids)}")
    print(f"Total stage tasks: {total_tasks}")
    print(f"Result rows: {len(rows)}")
    print(f"Execution time: {execution_time:.4f} seconds")

    print("\n========== WHAT TO INSPECT ==========")
    print(
        "1. Jobs: identify the actions that triggered execution."
    )
    print(
        "2. Stages: inspect where shuffle boundaries split execution."
    )
    print(
        "3. Tasks: each stage's task count indicates its partition-level work."
    )
    print(
        "4. Optimized Logical Plan: inspect filter placement "
        "and unnecessary column removal."
    )
    print(
        "5. Physical Plan: inspect Exchange, Sort, Join, "
        "and aggregate operators."
    )
