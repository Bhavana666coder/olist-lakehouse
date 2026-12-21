import json
import math
import sys
from pathlib import Path


LAYOUTS = {
    "files_200": (200, 217903263),
    "files_100": (100, 209937346),
    "files_50": (50, 194093604),
    "files_8": (8, 106544839),
    "files_2": (2, 43918610),
    "files_1": (1, 31147257),
}

CHECKSUMS = {
    "full_scan":
        "389c7bfee827a1a296a5e80a0237a085"
        "f4b1b4a299f76f3bb57acc9fe0b96273",

    "column_pruning":
        "81fa096edbfa1d8d302dff2c6fb4608e8"
        "304e573f3a6bbd740f4ecc0a74f7c6e",

    "aggregation":
        "81f837077b5460bcd53ff757698f33803"
        "de0aa23a2d69110d5728cc4178ce616",
}


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def validate(path, layout, workload, trial):

    path = Path(path)

    require(path.is_file(), "Log does not exist")

    content = path.read_text()

    prefix = "SMALL_FILE_BENCHMARK_JSON: "

    reports = [
        line[len(prefix):]
        for line in content.splitlines()
        if line.startswith(prefix)
    ]

    require(
        len(reports) == 1,
        "Expected exactly one benchmark report"
    )

    row = json.loads(reports[0])

    expected_files, expected_bytes = LAYOUTS[layout]

    expected = {
        "layout": layout,
        "workload": workload,
        "trial": trial,
        "spark_version": "3.5.1",
        "total_records": 1988820,
        "scan_output_rows": 1988820,
        "result_rows": 8 if workload == "aggregation" else 1,
        "result_checksum": CHECKSUMS[workload],
        "executors_before": 2,
        "executors_after": 2,
        "executor_memory": "1g",
        "executor_cores": "1",
        "shuffle_partitions": 50,
        "aqe_enabled": False,
        "max_partition_bytes": 134217728,
        "open_cost_bytes": 4194304,
        "selected_files": expected_files,
        "selected_file_bytes": expected_bytes,
    }

    for key, value in expected.items():

        require(
            row.get(key) == value,
            f"{key}: expected {value}, "
            f"found {row.get(key)}"
        )

    runtime = row["execution_time_seconds"]

    require(
        math.isfinite(runtime) and runtime > 0,
        "Invalid execution time"
    )

    partitions = row["input_scan_partitions"]

    require(
        isinstance(partitions, int) and partitions > 0,
        "Invalid input scan partition count"
    )

    for metric in ["scan_time_ms", "metadata_time_ms"]:

        value = row[metric]

        require(
            isinstance(value, int) and value >= 0,
            f"Invalid metric: {metric}"
        )

    require(
        row.get("application_id", "").startswith("application_"),
        "Invalid application ID"
    )

    require(
        "SMALL-FILE QUERY BENCHMARK COMPLETED"
        in content.splitlines(),
        "Missing completion marker"
    )

    return row


if __name__ == "__main__":

    try:

        require(
            len(sys.argv) == 5,
            "Usage: validate_run.py LOG LAYOUT WORKLOAD TRIAL"
        )

        result = validate(
            sys.argv[1],
            sys.argv[2],
            sys.argv[3],
            int(sys.argv[4])
        )

        print(
            f"VALIDATED: {result['layout']} | "
            f"{result['workload']} | "
            f"trial {result['trial']} | "
            f"{result['execution_time_seconds']}s | "
            f"{result['application_id']}"
        )

    except Exception as exc:

        print(f"VALIDATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
