import csv
import json
import math
import statistics as stats
from pathlib import Path

BASE = Path(__file__).resolve().parent
LOG_DIR = BASE / "logs"
OUTPUT_DIR = BASE / "analysis"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

FORMATS = ["csv", "parquet"]

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "filtered",
    "aggregation"
]

TRIALS = range(1, 6)

CHECKSUMS = {
    "full_scan":
        "f63a87f6e35b9afa747edf7c4b084fcd1bd986b303c7d2965f49f9b33d8bac18",

    "column_pruning":
        "747f30b510f3e66cb8cd46f8e2458d0bc5c9144a3d74a6ba83830d06aba2be4e",

    "filtered":
        "2c32b6c4557e94e28bb418eae659ab538dd25b3467deb8755872f19419bd98d4",

    "aggregation":
        "ff494753ba61f5f07d05230004d6d8eec30fe01407f3d9a0e73d6e8d5748354c"
}

raw_results = []
application_ids = set()


# -------------------------------------------
# 1. Read and validate all 40 benchmark logs
# -------------------------------------------

for workload in WORKLOADS:

    for data_format in FORMATS:

        for trial in TRIALS:

            path = LOG_DIR / (
                f"{data_format}_{workload}_trial_{trial}.log"
            )

            assert path.exists(), f"Missing log: {path}"

            content = path.read_text()

            matches = [
                line.split(":", 1)[1].strip()
                for line in content.splitlines()
                if line.startswith("FORMAT_BENCHMARK_JSON:")
            ]

            assert len(matches) == 1, path

            record = json.loads(matches[0])

            assert record["format"] == data_format
            assert record["workload"] == workload
            assert record["trial"] == trial

            assert record["executors_before"] == 2
            assert record["executors_after"] == 2
            assert record["executor_memory"] == "1g"
            assert record["executor_cores"] == "1"
            assert record["shuffle_partitions"] == 50
            assert record["aqe_enabled"] is False

            expected_records = (
                1929560
                if workload == "filtered"
                else 1988820
            )

            expected_groups = (
                8 if workload == "aggregation" else 1
            )

            assert record["total_records"] == expected_records
            assert record["result_rows"] == expected_groups

            assert (
                record["result_checksum"]
                == CHECKSUMS[workload]
            ), f"Checksum mismatch: {path}"

            runtime = record["execution_time_seconds"]

            assert math.isfinite(runtime)
            assert runtime > 0

            assert (
                "FORMAT QUERY BENCHMARK COMPLETED"
                in content
            ), f"Incomplete execution: {path}"

            app_id = record["application_id"]

            assert app_id not in application_ids

            application_ids.add(app_id)

            record["source_log"] = str(
                path.relative_to(BASE)
            )

            record["spark_ui_enabled"] = False

            record["format_execution_order"] = (
                "parquet_first"
                if trial % 2 == 0
                else "csv_first"
            )

            raw_results.append(record)

assert len(raw_results) == 40
assert len(application_ids) == 40


# -------------------------------------------
# 2. Calculate descriptive statistics
# -------------------------------------------

summary = []

for workload in WORKLOADS:

    for data_format in FORMATS:

        times = [
            row["execution_time_seconds"]
            for row in raw_results
            if row["workload"] == workload
            and row["format"] == data_format
        ]

        assert len(times) == 5

        mean = stats.mean(times)
        median = stats.median(times)
        stddev = stats.stdev(times)

        summary.append({
            "workload": workload,
            "format": data_format,
            "trials": len(times),
            "mean_seconds": round(mean, 4),
            "median_seconds": round(median, 4),
            "stddev_seconds": round(stddev, 4),
            "minimum_seconds": round(min(times), 4),
            "maximum_seconds": round(max(times), 4),
            "range_seconds": round(
                max(times) - min(times), 4
            ),
            "cv_pct": round(
                stddev / mean * 100, 4
            )
        })


# -------------------------------------------
# 3. Compare CSV and Parquet
# -------------------------------------------

comparisons = []
paired_results = []

for workload in WORKLOADS:

    csv_times = []
    parquet_times = []

    parquet_wins = 0
    csv_wins = 0
    ties = 0

    for trial in TRIALS:

        csv_record = next(
            row for row in raw_results
            if row["workload"] == workload
            and row["format"] == "csv"
            and row["trial"] == trial
        )

        parquet_record = next(
            row for row in raw_results
            if row["workload"] == workload
            and row["format"] == "parquet"
            and row["trial"] == trial
        )

        csv_time = csv_record[
            "execution_time_seconds"
        ]

        parquet_time = parquet_record[
            "execution_time_seconds"
        ]

        csv_times.append(csv_time)
        parquet_times.append(parquet_time)

        if parquet_time < csv_time:
            winner = "parquet"
            parquet_wins += 1

        elif csv_time < parquet_time:
            winner = "csv"
            csv_wins += 1

        else:
            winner = "tie"
            ties += 1

        paired_results.append({
            "workload": workload,
            "trial": trial,
            "csv_seconds": csv_time,
            "parquet_seconds": parquet_time,
            "runtime_reduction_pct": round(
                (csv_time - parquet_time)
                / csv_time * 100, 4
            ),
            "speedup": round(
                csv_time / parquet_time, 4
            ),
            "winner": winner
        })

    csv_mean = stats.mean(csv_times)
    parquet_mean = stats.mean(parquet_times)

    csv_median = stats.median(csv_times)
    parquet_median = stats.median(parquet_times)

    comparisons.append({
        "workload": workload,
        "csv_mean_seconds": round(csv_mean, 4),
        "parquet_mean_seconds": round(parquet_mean, 4),
        "mean_runtime_reduction_pct": round(
            (csv_mean - parquet_mean)
            / csv_mean * 100, 4
        ),
        "mean_speedup": round(
            csv_mean / parquet_mean, 4
        ),
        "csv_median_seconds": round(csv_median, 4),
        "parquet_median_seconds": round(
            parquet_median, 4
        ),
        "median_runtime_reduction_pct": round(
            (csv_median - parquet_median)
            / csv_median * 100, 4
        ),
        "median_speedup": round(
            csv_median / parquet_median, 4
        ),
        "parquet_wins": parquet_wins,
        "csv_wins": csv_wins,
        "ties": ties,
        "parquet_win_rate_pct": round(
            parquet_wins / 5 * 100, 4
        )
    })


# -------------------------------------------
# 4. Extract storage preparation metrics
# -------------------------------------------

preparation_log = LOG_DIR / "preparation.log"

content = preparation_log.read_text()

matches = [
    line.split(":", 1)[1].strip()
    for line in content.splitlines()
    if line.startswith("FORMAT_PREPARATION_JSON:")
]

assert len(matches) == 1

preparation_metrics = json.loads(matches[0])

assert (
    "ALL FORMAT PREPARATION CHECKS PASSED"
    in content
)


# -------------------------------------------
# 5. Save CSV and JSON outputs
# -------------------------------------------

def save_csv(filename, records):

    assert records

    path = OUTPUT_DIR / filename

    with path.open("w", newline="") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"Saved: {path.name}")


def save_json(filename, records):

    path = OUTPUT_DIR / filename

    with path.open("w") as file:
        json.dump(records, file, indent=2)

    print(f"Saved: {path.name}")


save_csv("raw_results.csv", raw_results)
save_json("raw_results.json", raw_results)

save_csv("summary.csv", summary)
save_json("summary.json", summary)

save_csv("comparisons.csv", comparisons)
save_json("comparisons.json", comparisons)

save_csv("paired_results.csv", paired_results)
save_json("paired_results.json", paired_results)

save_json(
    "storage_metrics.json",
    preparation_metrics
)


# -------------------------------------------
# 6. Print final performance report
# -------------------------------------------

print("\n" + "=" * 80)
print("FORMAT BENCHMARK STATISTICAL SUMMARY")
print("=" * 80)

for row in comparisons:

    print(f"\nWORKLOAD: {row['workload'].upper()}")

    print(
        "CSV mean:",
        row["csv_mean_seconds"],
        "seconds"
    )

    print(
        "Parquet mean:",
        row["parquet_mean_seconds"],
        "seconds"
    )

    print(
        "Mean runtime reduction:",
        row["mean_runtime_reduction_pct"],
        "%"
    )

    print(
        "Mean speedup:",
        row["mean_speedup"],
        "x"
    )

    print(
        "Median runtime reduction:",
        row["median_runtime_reduction_pct"],
        "%"
    )

    print(
        "Median speedup:",
        row["median_speedup"],
        "x"
    )

    print(
        "Parquet win rate:",
        row["parquet_win_rate_pct"],
        "%"
    )

total_parquet_wins = sum(
    row["parquet_wins"]
    for row in comparisons
)

total_csv_wins = sum(
    row["csv_wins"]
    for row in comparisons
)

total_ties = sum(
    row["ties"]
    for row in comparisons
)

assert len(summary) == 8
assert len(comparisons) == 4
assert len(paired_results) == 20

print("\n" + "=" * 80)
print("FINAL VALIDATION")
print("=" * 80)

print("Validated executions:", len(raw_results))
print("Unique application IDs:", len(application_ids))
print("Statistical summaries:", len(summary))
print("Workload comparisons:", len(comparisons))
print("Paired comparisons:", len(paired_results))
print("Parquet wins:", total_parquet_wins)
print("CSV wins:", total_csv_wins)
print("Ties:", total_ties)

print(
    "Overall Parquet win rate:",
    total_parquet_wins / len(paired_results) * 100,
    "%"
)

print("\nALL FORMAT ANALYSIS CHECKS PASSED")
