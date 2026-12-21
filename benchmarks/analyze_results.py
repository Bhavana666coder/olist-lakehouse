import csv
import json
import math
import statistics
from pathlib import Path


BASE = Path(__file__).resolve().parent

OUTPUT = BASE / "analysis"
OUTPUT.mkdir(exist_ok=True)

EXPECTED_CHECKSUM = (
    "62af2afd95dd058b1b10bd3511b872b758"
    "916ade3a0d0940abcfe561752ba254"
)

CONFIGS = {
    "baseline": (200, False, False),
    "reduced_shuffle": (50, False, False),
    "broadcast": (50, True, False),
    "aqe": (50, False, True),
    "combined": (50, True, True),
}

records = []
application_ids = set()


# ==========================================
# 1. Load and validate benchmark measurements
# ==========================================

for config, settings in CONFIGS.items():

    partitions, broadcast, aqe = settings

    for trial in range(1, 6):

        if trial <= 3:
            folder = BASE / "logs"
            phase = "original"
            spark_ui = True
        else:
            folder = BASE / "recovery_logs"
            phase = "recovery"
            spark_ui = False

        logfile = folder / f"{config}_trial_{trial}.log"

        if not logfile.exists():
            raise FileNotFoundError(logfile)

        lines = [
            line.split("BENCHMARK_JSON:", 1)[1].strip()
            for line in logfile.read_text().splitlines()
            if line.startswith("BENCHMARK_JSON:")
        ]

        if len(lines) != 1:
            raise ValueError(
                f"Expected exactly one JSON result: {logfile}"
            )

        result = json.loads(lines[0])

        expected = {
            "trial": trial,
            "shuffle_partitions": partitions,
            "broadcast": broadcast,
            "aqe": aqe,
            "executors": 2,
            "executor_memory": "1g",
            "executor_cores": "1",
            "result_rows": 1394,
            "total_items": 2253000,
            "result_checksum": EXPECTED_CHECKSUM,
        }

        for key, value in expected.items():

            if result.get(key) != value:
                raise ValueError(
                    f"{logfile}: Invalid {key}. "
                    f"Expected {value}, got {result.get(key)}"
                )

        app_id = result["application_id"]

        if app_id in application_ids:
            raise ValueError(
                f"Duplicate application ID: {app_id}"
            )

        application_ids.add(app_id)

        runtime = result["execution_time_seconds"]

        if not math.isfinite(runtime) or runtime <= 0:
            raise ValueError(
                f"Invalid runtime: {logfile}"
            )

        result["configuration"] = config
        result["phase"] = phase
        result["spark_ui_enabled"] = spark_ui
        result["source_log"] = str(
            logfile.relative_to(BASE)
        )

        records.append(result)


if len(records) != 25:
    raise ValueError("Expected exactly 25 measurements")

print("VALIDATION PASSED")
print("Measurements:", len(records))
print("Unique applications:", len(application_ids))
print("Matching checksums:", len(records))


# ==========================================
# 2. Export raw benchmark results
# ==========================================

with open(OUTPUT / "raw_results.csv", "w", newline="") as f:

    writer = csv.DictWriter(
        f,
        fieldnames=list(records[0].keys())
    )

    writer.writeheader()
    writer.writerows(records)


with open(OUTPUT / "raw_results.json", "w") as f:

    json.dump(records, f, indent=4)


# ==========================================
# 3. Calculate statistical summaries
# ==========================================

summary = []

for phase in ["original", "recovery", "combined_phases"]:

    selected = [
        row for row in records
        if phase == "combined_phases"
        or row["phase"] == phase
    ]

    baseline_times = [
        row["execution_time_seconds"]
        for row in selected
        if row["configuration"] == "baseline"
    ]

    baseline_mean = statistics.mean(baseline_times)

    for config in CONFIGS:

        times = [
            row["execution_time_seconds"]
            for row in selected
            if row["configuration"] == config
        ]

        mean = statistics.mean(times)
        median = statistics.median(times)
        stddev = statistics.stdev(times)

        reduction = (
            (baseline_mean - mean)
            / baseline_mean
        ) * 100

        speedup = baseline_mean / mean

        cv = (stddev / mean) * 100

        summary.append({
            "phase": phase,
            "configuration": config,
            "trials": len(times),
            "mean_seconds": round(mean, 4),
            "median_seconds": round(median, 4),
            "stddev_seconds": round(stddev, 4),
            "min_seconds": round(min(times), 4),
            "max_seconds": round(max(times), 4),
            "range_seconds": round(
                max(times) - min(times), 4
            ),
            "coefficient_of_variation_pct": round(cv, 2),
            "runtime_reduction_pct": round(reduction, 2),
            "speedup": round(speedup, 4),
        })


# ==========================================
# 4. Export statistical summaries
# ==========================================

with open(OUTPUT / "summary.csv", "w", newline="") as f:

    writer = csv.DictWriter(
        f,
        fieldnames=list(summary[0].keys())
    )

    writer.writeheader()
    writer.writerows(summary)


with open(OUTPUT / "summary.json", "w") as f:

    json.dump(summary, f, indent=4)


# ==========================================
# 5. Display statistical summaries
# ==========================================

for phase in ["original", "recovery", "combined_phases"]:

    print("\n" + "=" * 85)
    print("PHASE:", phase.upper())
    print("=" * 85)

    print(
        f"{'Configuration':<20}"
        f"{'Trials':>7}"
        f"{'Mean(s)':>12}"
        f"{'Median(s)':>12}"
        f"{'StdDev(s)':>12}"
        f"{'Reduction':>12}"
        f"{'Speedup':>10}"
    )

    for row in summary:

        if row["phase"] != phase:
            continue

        print(
            f"{row['configuration']:<20}"
            f"{row['trials']:>7}"
            f"{row['mean_seconds']:>12.2f}"
            f"{row['median_seconds']:>12.2f}"
            f"{row['stddev_seconds']:>12.2f}"
            f"{row['runtime_reduction_pct']:>11.2f}%"
            f"{row['speedup']:>9.2f}x"
        )


print("\nANALYSIS COMPLETED SUCCESSFULLY")
print("Output directory:", OUTPUT)
