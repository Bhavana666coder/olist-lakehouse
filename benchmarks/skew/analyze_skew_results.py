import csv
import json
import math
import statistics
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "join_logs"
OUTPUT_DIR = BASE_DIR / "analysis"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

MODES = [
    "baseline",
    "aqe",
    "salted",
    "broadcast"
]

EXPECTED_CHECKSUM = (
    "aca9d3f02f6543c90df24f68046390a7773c0f0bfec90b367490b79a82d75daa"
)

EXPECTED_RECORDS = 1988820
EXPECTED_GROUPS = 27

PREFIX = "SKEW_BENCHMARK_JSON:"


def save_json(filename, records):

    path = OUTPUT_DIR / filename

    with path.open("w") as file:
        json.dump(records, file, indent=2)

    print(f"Created: {path}")


def save_csv(filename, records):

    path = OUTPUT_DIR / filename

    with path.open("w", newline="") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"Created: {path}")


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def load_join_results():

    records = []
    application_ids = set()

    for trial in range(1, 6):

        for mode in MODES:

            path = LOG_DIR / f"{mode}_trial_{trial}.log"

            require(
                path.exists(),
                f"Missing log: {path}"
            )

            lines = path.read_text().splitlines()

            matches = [
                line[len(PREFIX):].strip()
                for line in lines
                if line.startswith(PREFIX)
            ]

            require(
                len(matches) == 1,
                f"Expected one benchmark result: {path}"
            )

            record = json.loads(matches[0])

            checks = {
                "mode": record["mode"] == mode,
                "trial": record["trial"] == trial,
                "aqe": record["aqe_enabled"] == (mode == "aqe"),
                "partitions": record["shuffle_partitions"] == 50,
                "executors_before": record["executors_before"] == 2,
                "executors_after": record["executors_after"] == 2,
                "memory": record["executor_memory"] == "1g",
                "cores": str(record["executor_cores"]) == "1",
                "records": record["total_records"] == EXPECTED_RECORDS,
                "groups": record["result_rows"] == EXPECTED_GROUPS,
                "checksum": record["result_checksum"] == EXPECTED_CHECKSUM,
                "completion": "SKEW JOIN BENCHMARK COMPLETED" in lines,
                "runtime": (
                    math.isfinite(record["execution_time_seconds"])
                    and record["execution_time_seconds"] > 0
                )
            }

            for name, passed in checks.items():

                require(
                    passed,
                    f"Validation failed: {name} in {path}"
                )

            app_id = record["application_id"]

            require(
                app_id not in application_ids,
                f"Duplicate application ID: {app_id}"
            )

            application_ids.add(app_id)

            record["session"] = (
                "original"
                if trial <= 3
                else "post_restart"
            )

            record["spark_ui_enabled"] = False

            record["source_log"] = str(
                path.relative_to(BASE_DIR)
            )

            records.append(record)

            print(
                f"VALIDATED: {mode:10s} "
                f"trial={trial} "
                f"time={record['execution_time_seconds']:.4f}s"
            )

    require(
        len(records) == 20,
        "Expected exactly 20 benchmark records"
    )

    return records


def summarize_join_results(records):

    summary = []

    sessions = {
        "original": [
            r for r in records
            if r["session"] == "original"
        ],
        "post_restart": [
            r for r in records
            if r["session"] == "post_restart"
        ],
        "combined_sessions": records
    }

    for session, session_records in sessions.items():

        baseline_times = [
            r["execution_time_seconds"]
            for r in session_records
            if r["mode"] == "baseline"
        ]

        baseline_mean = statistics.mean(baseline_times)

        baseline_median = statistics.median(
            baseline_times
        )

        for mode in MODES:

            selected = [
                r for r in session_records
                if r["mode"] == mode
            ]

            times = [
                r["execution_time_seconds"]
                for r in selected
            ]

            mean_time = statistics.mean(times)
            median_time = statistics.median(times)
            stddev = statistics.stdev(times)

            summary.append({
                "session": session,
                "configuration": mode,
                "trials": len(times),
                "mean_seconds": round(mean_time, 4),
                "median_seconds": round(median_time, 4),
                "stddev_seconds": round(stddev, 4),
                "min_seconds": round(min(times), 4),
                "max_seconds": round(max(times), 4),
                "range_seconds": round(max(times) - min(times), 4),
                "coefficient_of_variation_pct": round(
                    stddev / mean_time * 100, 2
                ),
                "mean_runtime_reduction_pct": round(
                    (baseline_mean - mean_time)
                    / baseline_mean * 100, 2
                ),
                "mean_speedup": round(
                    baseline_mean / mean_time, 4
                ),
                "median_runtime_reduction_pct": round(
                    (baseline_median - median_time)
                    / baseline_median * 100, 2
                ),
                "median_speedup": round(
                    baseline_median / median_time, 4
                ),
                "skew_marker_detected_trials": sum(
                    r["skew_plan_marker_detected"]
                    for r in selected
                )
            })

    return summary


def load_partition_results():

    path = BASE_DIR / "adaptive_salting.log"

    require(
        path.exists(),
        f"Missing partition log: {path}"
    )

    lines = path.read_text().splitlines()

    partition_records = []
    partition_counts = []

    for line in lines:

        if line.startswith("ADAPTIVE_JSON:"):

            record = json.loads(
                line.split(":", 1)[1].strip()
            )

            partition_records.append(record)

        elif line.startswith("ADAPTIVE_COUNTS_JSON:"):

            record = json.loads(
                line.split(":", 1)[1].strip()
            )

            partition_counts.append(record)

    require(
        len(partition_records) == 5,
        "Expected five partition strategy summaries"
    )

    require(
        len(partition_counts) == 5,
        "Expected five partition count records"
    )

    return partition_records, partition_counts


def print_summary(summary):

    for session in [
        "original",
        "post_restart",
        "combined_sessions"
    ]:

        print("\n" + "=" * 85)
        print(session.upper())
        print("=" * 85)

        print(
            f"{'Configuration':<15}"
            f"{'Mean(s)':>12}"
            f"{'Median(s)':>12}"
            f"{'Stddev(s)':>12}"
            f"{'Reduction%':>14}"
            f"{'Speedup':>12}"
        )

        for record in summary:

            if record["session"] != session:
                continue

            print(
                f"{record['configuration']:<15}"
                f"{record['mean_seconds']:>12.4f}"
                f"{record['median_seconds']:>12.4f}"
                f"{record['stddev_seconds']:>12.4f}"
                f"{record['mean_runtime_reduction_pct']:>14.2f}"
                f"{record['mean_speedup']:>12.4f}"
            )


def main():

    print("=" * 70)
    print("OLIST SKEW BENCHMARK STATISTICAL ANALYSIS")
    print("=" * 70)

    records = load_join_results()

    summary = summarize_join_results(records)

    save_csv("raw_results.csv", records)
    save_json("raw_results.json", records)

    save_csv("summary.csv", summary)
    save_json("summary.json", summary)

    print_summary(summary)

    partition_records, partition_counts = (
        load_partition_results()
    )

    save_csv(
        "partition_summary.csv",
        partition_records
    )

    save_json(
        "partition_summary.json",
        partition_records
    )

    save_json(
        "partition_counts.json",
        partition_counts
    )

    print("\n" + "=" * 70)
    print("VALIDATION SUMMARY")
    print("=" * 70)

    print(f"Total join benchmarks: {len(records)}")

    print(f"Statistical summaries: {len(summary)}")

    print(
        f"Unique result checksums: "
        f"{len(set(r['result_checksum'] for r in records))}"
    )

    print(
        f"Unique application IDs: "
        f"{len(set(r['application_id'] for r in records))}"
    )

    print(
        f"Partition strategies: "
        f"{len(partition_records)}"
    )

    print(
        f"AQE skew marker detections: "
        f"{sum(r['skew_plan_marker_detected'] for r in records)}"
    )

    print("\nALL SKEW ANALYSIS CHECKS PASSED")


if __name__ == "__main__":
    main()
