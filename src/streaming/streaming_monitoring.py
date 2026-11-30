
def print_streaming_status(query):
    """
    Print current streaming query status.
    """

    print("\n========== STREAMING STATUS ==========")

    print(f"Query ID: {query.id}")
    print(f"Run ID: {query.runId}")
    print(f"Active: {query.isActive}")

    print(f"Status: {query.status}")

    print("======================================\n")



def print_streaming_progress(query):
    progress = query.lastProgress

    if progress is None:
        print("No streaming progress available yet.")
        return

    print("\n========== STREAMING PROGRESS ==========")

    print(f"Batch ID: {progress['batchId']}")
    print(f"Input Rows: {progress['numInputRows']}")
    print(f"Input Rate: {progress['inputRowsPerSecond']}")
    print(f"Processing Rate: {progress['processedRowsPerSecond']}")

    print("\nEvent Time Metrics:")
    print(progress.get("eventTime", {}))

    print("\nState Operator Metrics:")

    for operator in progress.get("stateOperators", []):
        print(f"Operator: {operator.get('operatorName')}")
        print(
            "Rows Dropped By Watermark:",
            operator.get("numRowsDroppedByWatermark", 0)
        )
        print(
            "Rows Total:",
            operator.get("numRowsTotal", 0)
        )

    print("========================================\n")



def print_streaming_exception(query):
    """
    Print streaming query exception, if available.
    """

    exception = query.exception()

    if exception is not None:
        print("\nSTREAMING QUERY FAILED")
        print(exception)
