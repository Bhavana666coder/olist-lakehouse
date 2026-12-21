import csv
import json
import statistics
from collections import Counter
from pathlib import Path

from validate_run import validate


BASE = Path(__file__).resolve().parent
LOG_DIR = BASE / "logs"
OUTPUT_DIR = BASE / "analysis"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

LAYOUTS = [
    "files_200",
    "files_100",
    "files_50",
    "files_8",
    "files_2",
    "files_1",
]

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "aggregation",
]

SESSIONS = {
    "application_1797833409156": "original_session",
    "application_1797861474334": "post_restart_session",
}

GROUPS = {
    "original_session": [1],
    "post_restart_session": [2, 3, 4, 5],
    "combined_sessions": [1, 2, 3, 4, 5],
}


def save_results(name, rows):

    assert rows, f"No results for {name}"

    csv_path = OUTPUT_DIR / f"{name}.csv"
    json_path = OUTPUT_DIR / f"{name}.json"

    with csv_path.open("w", newline="") as f:

        writer = csv.DictWriter(
            f,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)

    json_path.write_text(
        json.dumps(rows, indent=2)
    )

    print(f"CREATED: {csv_path.name}")
    print(f"CREATED: {json_path.name}")


def percentage_reduction(baseline, optimized):

    if baseline == 0:
        return None

    return round(
        (baseline - optimized) / baseline * 100,
        4
    )


def rounded(value):

    return round(value, 4)


# ==========================================================
# 1. VALIDATE ALL 90 EXECUTIONS
# ==========================================================

raw_results = []
application_ids = set()

for trial in range(1, 6):

    for workload in WORKLOADS:

        for layout in LAYOUTS:

            path = LOG_DIR / (
                f"{layout}_{workload}_trial_{trial}.log"
            )

            row = validate(
                path,
                layout,
                workload,
                trial
            )

            application_id = row["application_id"]

            assert application_id not in application_ids, (
                f"Duplicate application: {application_id}"
            )

            application_ids.add(application_id)

            session_id = application_id.rsplit("_", 1)[0]

            assert session_id in SESSIONS, (
                f"Unexpected session: {session_id}"
            )

            session = SESSIONS[session_id]

            expected_session = (
                "original_session"
                if trial == 1
                else "post_restart_session"
            )

            assert session == expected_session

            raw_results.append({
                "application_id": application_id,
                "session_id": session_id,
                "session": session,
                "trial": trial,
                "layout": layout,
                "workload": workload,
                "spark_version": row["spark_version"],
                "executors_before": row["executors_before"],
                "executors_after": row["executors_after"],
                "executor_memory": row["executor_memory"],
                "executor_cores": row["executor_cores"],
                "shuffle_partitions": row["shuffle_partitions"],
                "aqe_enabled": row["aqe_enabled"],
                "spark_ui_enabled": False,
                "max_partition_bytes": row["max_partition_bytes"],
                "open_cost_bytes": row["open_cost_bytes"],
                "total_records": row["total_records"],
                "result_rows": row["result_rows"],
                "result_checksum": row["result_checksum"],
                "execution_time_seconds":
                    row["execution_time_seconds"],
                "selected_files": row["selected_files"],
                "selected_file_bytes":
                    row["selected_file_bytes"],
                "selected_file_mib": rounded(
                    row["selected_file_bytes"] / 1024**2
                ),
                "input_scan_partitions":
                    row["input_scan_partitions"],
                "scan_output_rows": row["scan_output_rows"],
                "scan_time_ms": row["scan_time_ms"],
                "metadata_time_ms": row["metadata_time_ms"],
                "source_log": str(path.relative_to(BASE)),
            })

            print(
                f"VALIDATED: Trial {trial} | "
                f"{workload} | {layout}"
            )


assert len(raw_results) == 90
assert len(application_ids) == 90

session_counts = Counter(
    row["session"] for row in raw_results
)

assert session_counts["original_session"] == 18
assert session_counts["post_restart_session"] == 72


# ==========================================================
# 2. STATISTICAL SUMMARY
# ==========================================================

summary = []

for group, trials in GROUPS.items():

    for workload in WORKLOADS:

        baseline = [
            row["execution_time_seconds"]
            for row in raw_results
            if row["trial"] in trials
            and row["workload"] == workload
            and row["layout"] == "files_200"
        ]

        baseline_mean = statistics.mean(baseline)
        baseline_median = statistics.median(baseline)

        for layout in LAYOUTS:

            rows = [
                row for row in raw_results
                if row["trial"] in trials
                and row["workload"] == workload
                and row["layout"] == layout
            ]

            assert len(rows) == len(trials)

            times = [
                row["execution_time_seconds"]
                for row in rows
            ]

            mean = statistics.mean(times)
            median = statistics.median(times)

            stddev = (
                statistics.stdev(times)
                if len(times) > 1
                else None
            )

            summary.append({
                "session_group": group,
                "workload": workload,
                "layout": layout,
                "trials": len(times),
                "mean_seconds": rounded(mean),
                "median_seconds": rounded(median),
                "stddev_seconds": (
                    rounded(stddev)
                    if stddev is not None
                    else None
                ),
                "minimum_seconds": rounded(min(times)),
                "maximum_seconds": rounded(max(times)),
                "range_seconds": rounded(
                    max(times) - min(times)
                ),
                "cv_pct": (
                    rounded(stddev / mean * 100)
                    if stddev is not None
                    else None
                ),
                "mean_reduction_pct":
                    percentage_reduction(
                        baseline_mean, mean
                    ),
                "median_reduction_pct":
                    percentage_reduction(
                        baseline_median, median
                    ),
                "mean_speedup": rounded(
                    baseline_mean / mean
                ),
                "median_speedup": rounded(
                    baseline_median / median
                ),
            })


# ==========================================================
# 3. PAIRED COMPARISONS
# ==========================================================

lookup = {
    (
        row["trial"],
        row["workload"],
        row["layout"]
    ): row
    for row in raw_results
}

paired_results = []

for trial in range(1, 6):

    for workload in WORKLOADS:

        baseline = lookup[
            (trial, workload, "files_200")
        ]

        for layout in LAYOUTS[1:]:

            optimized = lookup[
                (trial, workload, layout)
            ]

            assert (
                baseline["result_checksum"]
                == optimized["result_checksum"]
            )

            assert (
                baseline["session"]
                == optimized["session"]
            )

            t_base = baseline["execution_time_seconds"]
            t_opt = optimized["execution_time_seconds"]

            outcome = (
                "win" if t_opt < t_base
                else "loss" if t_opt > t_base
                else "tie"
            )

            paired_results.append({
                "trial": trial,
                "session": baseline["session"],
                "workload": workload,
                "layout": layout,
                "baseline_seconds": t_base,
                "optimized_seconds": t_opt,
                "runtime_reduction_pct":
                    percentage_reduction(t_base, t_opt),
                "speedup": rounded(t_base / t_opt),
                "outcome": outcome,
            })


# ==========================================================
# 4. WIN RATE SUMMARY
# ==========================================================

comparisons = []

for group, trials in GROUPS.items():

    for workload in WORKLOADS:

        for layout in LAYOUTS[1:]:

            rows = [
                row for row in paired_results
                if row["trial"] in trials
                and row["workload"] == workload
                and row["layout"] == layout
            ]

            wins = sum(
                row["outcome"] == "win"
                for row in rows
            )

            losses = sum(
                row["outcome"] == "loss"
                for row in rows
            )

            ties = sum(
                row["outcome"] == "tie"
                for row in rows
            )

            comparisons.append({
                "session_group": group,
                "workload": workload,
                "layout": layout,
                "comparisons": len(rows),
                "wins": wins,
                "losses": losses,
                "ties": ties,
                "win_rate_pct": rounded(
                    wins / len(rows) * 100
                ),
                "median_paired_reduction_pct": rounded(
                    statistics.median(
                        row["runtime_reduction_pct"]
                        for row in rows
                    )
                ),
            })


# ==========================================================
# 5. SCAN METRICS SUMMARY
# ==========================================================

scan_summary = []

for group, trials in GROUPS.items():

    for workload in WORKLOADS:

        baseline = [
            row for row in raw_results
            if row["trial"] in trials
            and row["workload"] == workload
            and row["layout"] == "files_200"
        ]

        baseline_scan = statistics.mean(
            row["scan_time_ms"]
            for row in baseline
        )

        baseline_metadata = statistics.mean(
            row["metadata_time_ms"]
            for row in baseline
        )

        for layout in LAYOUTS:

            rows = [
                row for row in raw_results
                if row["trial"] in trials
                and row["workload"] == workload
                and row["layout"] == layout
            ]

            scan_times = [
                row["scan_time_ms"]
                for row in rows
            ]

            metadata_times = [
                row["metadata_time_ms"]
                for row in rows
            ]

            partitions = [
                row["input_scan_partitions"]
                for row in rows
            ]

            scan_mean = statistics.mean(scan_times)

            metadata_mean = statistics.mean(
                metadata_times
            )

            scan_summary.append({
                "session_group": group,
                "workload": workload,
                "layout": layout,
                "trials": len(rows),
                "selected_files":
                    rows[0]["selected_files"],
                "selected_file_mib":
                    rows[0]["selected_file_mib"],
                "mean_scan_time_ms":
                    rounded(scan_mean),
                "median_scan_time_ms":
                    rounded(statistics.median(scan_times)),
                "mean_metadata_time_ms":
                    rounded(metadata_mean),
                "median_metadata_time_ms":
                    rounded(statistics.median(metadata_times)),
                "mean_input_scan_partitions":
                    rounded(statistics.mean(partitions)),
                "minimum_input_scan_partitions":
                    min(partitions),
                "maximum_input_scan_partitions":
                    max(partitions),
                "scan_time_reduction_pct":
                    percentage_reduction(
                        baseline_scan, scan_mean
                    ),
                "metadata_time_reduction_pct":
                    percentage_reduction(
                        baseline_metadata, metadata_mean
                    ),
            })


# ==========================================================
# 6. FINAL VALIDATION AND EXPORT
# ==========================================================

assert len(summary) == 54
assert len(paired_results) == 75
assert len(comparisons) == 45
assert len(scan_summary) == 54

save_results("raw_results", raw_results)
save_results("summary", summary)
save_results("paired_results", paired_results)
save_results("comparisons", comparisons)
save_results("scan_summary", scan_summary)


# ==========================================================
# 7. PRINT RESULTS
# ==========================================================

for group in GROUPS:

    for workload in WORKLOADS:

        print("\n" + "=" * 110)
        print(f"{group.upper()} | {workload.upper()}")
        print("=" * 110)

        print(
            f"{'Layout':15s}"
            f"{'Mean(s)':>12s}"
            f"{'Median(s)':>12s}"
            f"{'StdDev(s)':>12s}"
            f"{'Mean Red%':>12s}"
            f"{'Median Red%':>14s}"
            f"{'Speedup':>12s}"
        )

        rows = [
            row for row in summary
            if row["session_group"] == group
            and row["workload"] == workload
        ]

        for row in rows:

            stddev = row["stddev_seconds"]

            stddev_text = (
                f"{stddev:.4f}"
                if stddev is not None
                else "N/A"
            )

            print(
                f"{row['layout']:15s}"
                f"{row['mean_seconds']:12.4f}"
                f"{row['median_seconds']:12.4f}"
                f"{stddev_text:>12s}"
                f"{row['mean_reduction_pct']:12.2f}"
                f"{row['median_reduction_pct']:14.2f}"
                f"{row['mean_speedup']:12.4f}"
            )

        fastest_mean = min(
            rows,
            key=lambda row: row["mean_seconds"]
        )

        fastest_median = min(
            rows,
            key=lambda row: row["median_seconds"]
        )

        print(
            "\nFastest mean layout:",
            fastest_mean["layout"]
        )

        print(
            "Fastest median layout:",
            fastest_median["layout"]
        )


print("\n" + "=" * 80)
print("ALL SMALL-FILE STATISTICAL ANALYSIS CHECKS PASSED")
print("=" * 80)

print("Validated executions:       ", len(raw_results))
print("Unique YARN applications:   ", len(application_ids))
print("Original session runs:      ", session_counts["original_session"])
print("Post-restart session runs:  ", session_counts["post_restart_session"])
print("Statistical summaries:      ", len(summary))
print("Paired comparisons:         ", len(paired_results))
print("Win-rate summaries:         ", len(comparisons))
print("Scan metric summaries:      ", len(scan_summary))
print("New analysis files:          10")
print("Checksum validation:         PASSED")
print("Data correctness:            PASSED")
