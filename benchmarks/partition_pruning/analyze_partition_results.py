import csv
import json
import math
import statistics
from pathlib import Path


BASE = Path(__file__).resolve().parent
LOG_DIR = BASE / "logs"
OUTPUT_DIR = BASE / "analysis"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

WORKLOADS = [
    "full_scan",
    "high_selectivity",
    "medium_selectivity",
    "low_selectivity",
    "very_low_selectivity",
]

LAYOUTS = ["unpartitioned", "partitioned"]

EXPECTED_COUNTS = {
    "full_scan": 1988820,
    "high_selectivity": 1929560,
    "medium_selectivity": 46820,
    "low_selectivity": 12500,
    "very_low_selectivity": 40,
}

EXPECTED_PARTITIONED = {
    "full_scan": (64, 106319319, 8),
    "high_selectivity": (8, 103439692, 1),
    "medium_selectivity": (24, 2245349, 3),
    "low_selectivity": (8, 573990, 1),
    "very_low_selectivity": (8, 20283, 1),
}

EXPECTED_CHECKSUMS = {
    "full_scan":
        "ece7ed5512a8e2861cb2c79e0cbeedc4a4925320a502435fd1b62585e35efb3e",
    "high_selectivity":
        "9139c476e315e3261041eb1c7507548c68289dc134849808fe6db145915c83ac",
    "medium_selectivity":
        "88a82f3bc3f7bb98979937f29c4053af9a5d3423374575a4dc1440eeeb7544e3",
    "low_selectivity":
        "93f61f8e332c80b3f93871b642b6cf1bef51740d909b632fd1baaab5a08dfb2a",
    "very_low_selectivity":
        "57ebbad38cb6d2ab92423053231d25ac996464f842716fce0fda87e9e3ba7a7c",
}

TOTAL_RECORDS = 1988820

PREFIX = "PARTITION_BENCHMARK_JSON: "

raw_results = []
application_ids = set()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def reduction(before, after):
    if before == 0:
        return None
    return round((before - after) / before * 100, 4)


def speedup(before, after):
    if after == 0:
        return None
    return round(before / after, 4)


def write_json(filename, records):
    path = OUTPUT_DIR / filename

    with path.open("w", encoding="utf-8") as file:
        json.dump(records, file, indent=2)

    print(f"Saved: {path}")


def write_csv(filename, records):
    require(bool(records), f"No records for {filename}")

    path = OUTPUT_DIR / filename

    fields = list(dict.fromkeys(
        key for record in records for key in record
    ))

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)

    print(f"Saved: {path}")


def load_benchmark(layout, workload, trial):

    path = LOG_DIR / f"{layout}_{workload}_trial_{trial}.log"

    require(path.exists(), f"Missing log: {path}")

    lines = path.read_text(
        encoding="utf-8",
        errors="replace"
    ).splitlines()

    matches = [
        line[len(PREFIX):]
        for line in lines
        if line.startswith(PREFIX)
    ]

    require(
        len(matches) == 1,
        f"Expected one JSON result: {path}"
    )

    require(
        "PARTITION QUERY BENCHMARK COMPLETED" in lines,
        f"Missing completion marker: {path}"
    )

    result = json.loads(matches[0])

    require(result["layout"] == layout, str(path))
    require(result["workload"] == workload, str(path))
    require(result["trial"] == trial, str(path))

    require(result["executors_before"] == 2, str(path))
    require(result["executors_after"] == 2, str(path))
    require(result["executor_memory"] == "1g", str(path))
    require(str(result["executor_cores"]) == "1", str(path))
    require(result["shuffle_partitions"] == 50, str(path))
    require(result["aqe_enabled"] is False, str(path))

    require(
        result["total_records"] == EXPECTED_COUNTS[workload],
        f"Record count mismatch: {path}"
    )

    require(
        result["result_checksum"] == EXPECTED_CHECKSUMS[workload],
        f"Checksum mismatch: {path}"
    )

    require(result["result_rows"] == 1, str(path))

    runtime = result["execution_time_seconds"]

    require(
        math.isfinite(runtime) and runtime > 0,
        f"Invalid runtime: {path}"
    )

    if layout == "partitioned":
        files, size, partitions = EXPECTED_PARTITIONED[workload]

        require(result["selected_files"] == files, str(path))
        require(result["selected_file_bytes"] == size, str(path))
        require(
            result["selected_partitions"] == partitions,
            str(path)
        )
    else:
        require(result["selected_files"] == 8, str(path))
        require(
            result["selected_file_bytes"] == 106560838,
            str(path)
        )

    app_id = result["application_id"]

    require(
        app_id not in application_ids,
        f"Duplicate application ID: {app_id}"
    )

    application_ids.add(app_id)

    if app_id.startswith("application_1797755519552_"):
        session = "before_restart"
    elif app_id.startswith("application_1797833409156_"):
        session = "after_restart"
    else:
        session = "other_session"

    scan_metrics = result.get("scan_metrics", [])

    require(
        len(scan_metrics) > 0,
        f"Missing scan metrics: {path}"
    )

    def metric_total(name):
        values = [
            node["metrics"][name]
            for node in scan_metrics
            if name in node.get("metrics", {})
        ]
        return sum(values) if values else None

    require(
        metric_total("numFiles") == result["selected_files"],
        f"Scan file count mismatch: {path}"
    )

    require(
        metric_total("filesSize") == result["selected_file_bytes"],
        f"Scan file size mismatch: {path}"
    )

    scan_rows = metric_total("numOutputRows")

    require(
        scan_rows is not None
        and result["total_records"] <= scan_rows <= TOTAL_RECORDS,
        f"Invalid scan output rows: {path}"
    )

    return {
        "application_id": app_id,
        "session": session,
        "layout": layout,
        "workload": workload,
        "trial": trial,
        "executors_before": result["executors_before"],
        "executors_after": result["executors_after"],
        "executor_memory": result["executor_memory"],
        "executor_cores": result["executor_cores"],
        "shuffle_partitions": result["shuffle_partitions"],
        "aqe_enabled": result["aqe_enabled"],
        "spark_ui_enabled": False,
        "total_records": result["total_records"],
        "selectivity_pct": result["selectivity_pct"],
        "execution_time_seconds": runtime,
        "result_checksum": result["result_checksum"],
        "selected_files": result["selected_files"],
        "selected_file_bytes": result["selected_file_bytes"],
        "selected_file_mib": round(
            result["selected_file_bytes"] / 1024**2, 6
        ),
        "selected_partitions": result["selected_partitions"],
        "scan_time_ms": metric_total("scanTime"),
        "metadata_time_ms": metric_total("metadataTime"),
        "pruning_time_ms": metric_total("pruningTime"),
        "scan_output_rows": scan_rows,
        "source_log": path.name,
    }


print("=" * 70)
print("PARTITION PRUNING BENCHMARK ANALYSIS")
print("=" * 70)

for trial in range(1, 6):
    for workload in WORKLOADS:
        for layout in LAYOUTS:

            record = load_benchmark(layout, workload, trial)
            raw_results.append(record)

            print(
                f"VALIDATED | Trial {trial} | "
                f"{layout:14s} | {workload:22s} | "
                f"{record['execution_time_seconds']:.4f}s"
            )

require(len(raw_results) == 50, "Expected 50 results")
require(len(application_ids) == 50, "Expected 50 unique apps")


# --------------------------------------------------
# Statistical summaries
# --------------------------------------------------

summary = []

sessions = sorted({
    record["session"] for record in raw_results
})

for scope in ["all_sessions"] + sessions:

    for workload in WORKLOADS:
        for layout in LAYOUTS:

            records = [
                row for row in raw_results
                if row["workload"] == workload
                and row["layout"] == layout
                and (
                    scope == "all_sessions"
                    or row["session"] == scope
                )
            ]

            if not records:
                continue

            times = [
                row["execution_time_seconds"]
                for row in records
            ]

            mean = statistics.mean(times)

            stddev = (
                statistics.stdev(times)
                if len(times) > 1
                else None
            )

            summary.append({
                "scope": scope,
                "workload": workload,
                "layout": layout,
                "trials": len(times),
                "mean_seconds": round(mean, 4),
                "median_seconds": round(
                    statistics.median(times), 4
                ),
                "stddev_seconds": (
                    round(stddev, 4)
                    if stddev is not None else None
                ),
                "minimum_seconds": min(times),
                "maximum_seconds": max(times),
                "range_seconds": round(
                    max(times) - min(times), 4
                ),
                "cv_pct": (
                    round(stddev / mean * 100, 4)
                    if stddev is not None else None
                ),
            })


# --------------------------------------------------
# Paired trial comparisons
# --------------------------------------------------

paired_results = []

for trial in range(1, 6):
    for workload in WORKLOADS:

        u = next(
            row for row in raw_results
            if row["trial"] == trial
            and row["workload"] == workload
            and row["layout"] == "unpartitioned"
        )

        p = next(
            row for row in raw_results
            if row["trial"] == trial
            and row["workload"] == workload
            and row["layout"] == "partitioned"
        )

        require(
            u["result_checksum"] == p["result_checksum"],
            "Paired checksum mismatch"
        )

        ut = u["execution_time_seconds"]
        pt = p["execution_time_seconds"]

        if pt < ut:
            winner = "partitioned"
        elif ut < pt:
            winner = "unpartitioned"
        else:
            winner = "tie"

        paired_results.append({
            "trial": trial,
            "workload": workload,
            "unpartitioned_session": u["session"],
            "partitioned_session": p["session"],
            "same_session": u["session"] == p["session"],
            "unpartitioned_seconds": ut,
            "partitioned_seconds": pt,
            "runtime_reduction_pct": reduction(ut, pt),
            "speedup": speedup(ut, pt),
            "winner": winner,
            "selected_file_reduction_pct": reduction(
                u["selected_file_bytes"],
                p["selected_file_bytes"]
            ),
            "scan_row_reduction_pct": reduction(
                u["scan_output_rows"],
                p["scan_output_rows"]
            ),
        })


# --------------------------------------------------
# Workload-level comparisons
# --------------------------------------------------

comparisons = []

for workload in WORKLOADS:

    u = next(
        row for row in summary
        if row["scope"] == "all_sessions"
        and row["workload"] == workload
        and row["layout"] == "unpartitioned"
    )

    p = next(
        row for row in summary
        if row["scope"] == "all_sessions"
        and row["workload"] == workload
        and row["layout"] == "partitioned"
    )

    pairs = [
        row for row in paired_results
        if row["workload"] == workload
    ]

    wins = sum(
        row["winner"] == "partitioned"
        for row in pairs
    )

    comparisons.append({
        "workload": workload,
        "unpartitioned_mean_seconds": u["mean_seconds"],
        "partitioned_mean_seconds": p["mean_seconds"],
        "mean_runtime_reduction_pct": reduction(
            u["mean_seconds"], p["mean_seconds"]
        ),
        "mean_speedup": speedup(
            u["mean_seconds"], p["mean_seconds"]
        ),
        "unpartitioned_median_seconds": u["median_seconds"],
        "partitioned_median_seconds": p["median_seconds"],
        "median_runtime_reduction_pct": reduction(
            u["median_seconds"], p["median_seconds"]
        ),
        "median_speedup": speedup(
            u["median_seconds"], p["median_seconds"]
        ),
        "partitioned_wins": wins,
        "unpartitioned_wins": sum(
            row["winner"] == "unpartitioned"
            for row in pairs
        ),
        "ties": sum(
            row["winner"] == "tie"
            for row in pairs
        ),
        "partitioned_win_rate_pct": wins / len(pairs) * 100,
    })


# --------------------------------------------------
# Scan-level analysis
# --------------------------------------------------

scan_summary = []

for workload in WORKLOADS:

    records = [
        row for row in raw_results
        if row["workload"] == workload
    ]

    u = [
        row for row in records
        if row["layout"] == "unpartitioned"
    ]

    p = [
        row for row in records
        if row["layout"] == "partitioned"
    ]

    def mean_metric(rows, metric):
        values = [
            row[metric] for row in rows
            if row[metric] is not None
        ]
        return statistics.mean(values) if values else None

    u_bytes = mean_metric(u, "selected_file_bytes")
    p_bytes = mean_metric(p, "selected_file_bytes")

    u_rows = mean_metric(u, "scan_output_rows")
    p_rows = mean_metric(p, "scan_output_rows")

    u_scan = mean_metric(u, "scan_time_ms")
    p_scan = mean_metric(p, "scan_time_ms")

    u_meta = mean_metric(u, "metadata_time_ms")
    p_meta = mean_metric(p, "metadata_time_ms")

    scan_summary.append({
        "workload": workload,
        "returned_records": EXPECTED_COUNTS[workload],
        "selectivity_pct": round(
            EXPECTED_COUNTS[workload] / TOTAL_RECORDS * 100, 6
        ),
        "unpartitioned_selected_files": u[0]["selected_files"],
        "partitioned_selected_files": p[0]["selected_files"],
        "unpartitioned_selected_bytes": int(u_bytes),
        "partitioned_selected_bytes": int(p_bytes),
        "selected_file_reduction_pct": reduction(
            u_bytes, p_bytes
        ),
        "unpartitioned_mean_scan_rows": round(u_rows, 2),
        "partitioned_mean_scan_rows": round(p_rows, 2),
        "scan_row_reduction_pct": reduction(u_rows, p_rows),
        "unpartitioned_mean_scan_time_ms": u_scan,
        "partitioned_mean_scan_time_ms": p_scan,
        "scan_time_reduction_pct": (
            reduction(u_scan, p_scan)
            if u_scan is not None and p_scan is not None
            else None
        ),
        "unpartitioned_mean_metadata_time_ms": u_meta,
        "partitioned_mean_metadata_time_ms": p_meta,
    })


# --------------------------------------------------
# Save reports
# --------------------------------------------------

require(len(paired_results) == 25, "Expected 25 pairs")
require(len(comparisons) == 5, "Expected 5 comparisons")
require(len(scan_summary) == 5, "Expected 5 scan summaries")

datasets = {
    "raw_results": raw_results,
    "summary": summary,
    "paired_results": paired_results,
    "comparisons": comparisons,
    "scan_summary": scan_summary,
}

print("\nSAVING ANALYSIS REPORTS")

for name, records in datasets.items():
    write_csv(f"{name}.csv", records)
    write_json(f"{name}.json", records)


# --------------------------------------------------
# Print final results
# --------------------------------------------------

print("\n" + "=" * 70)
print("WORKLOAD PERFORMANCE COMPARISON")
print("=" * 70)

for row in comparisons:
    print(
        f"{row['workload']:22s} | "
        f"Mean reduction: "
        f"{row['mean_runtime_reduction_pct']:8.2f}% | "
        f"Median reduction: "
        f"{row['median_runtime_reduction_pct']:8.2f}% | "
        f"Wins: {row['partitioned_wins']}/5"
    )

print("\nSESSION DISTRIBUTION")

for session in sessions:
    count = sum(
        row["session"] == session
        for row in raw_results
    )
    print(f"{session}: {count} executions")

cross_session_pairs = [
    row for row in paired_results
    if not row["same_session"]
]

print("\nCROSS-SESSION PAIRS")

for row in cross_session_pairs:
    print(
        f"Trial {row['trial']} | "
        f"{row['workload']} | "
        f"{row['unpartitioned_session']} vs "
        f"{row['partitioned_session']}"
    )

total_wins = sum(
    row["winner"] == "partitioned"
    for row in paired_results
)

print("\n" + "=" * 70)
print("ALL PARTITION ANALYSIS CHECKS PASSED")
print("=" * 70)
print(f"Validated executions: {len(raw_results)}")
print(f"Unique applications:  {len(application_ids)}")
print(f"Paired comparisons:   {len(paired_results)}")
print(f"Workloads:            {len(comparisons)}")
print(f"Partitioned wins:     {total_wins}/25")
print(f"Cross-session pairs:  {len(cross_session_pairs)}")
print(f"Generated reports:    {len(datasets) * 2}")
