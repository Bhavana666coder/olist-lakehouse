import json
from pathlib import Path
from collections import Counter


BASE = Path(__file__).resolve().parent

EXPERIMENTS = {
    "spark_query_optimization": {
        "path": "analysis/raw_results.json",
        "expected": 25,
        "figures": "figures",
        "expected_figures": 5,
    },
    "data_skew_optimization": {
        "path": "skew/analysis/raw_results.json",
        "expected": 20,
        "figures": "skew/figures",
        "expected_figures": 7,
    },
    "csv_vs_parquet": {
        "path": "formats/analysis/raw_results.json",
        "expected": 40,
        "figures": "formats/figures",
        "expected_figures": 9,
    },
    "partition_pruning": {
        "path": "partition_pruning/analysis/raw_results.json",
        "expected": 50,
        "figures": "partition_pruning/figures",
        "expected_figures": 12,
    },
    "small_file_optimization": {
        "path": "small_files/analysis/raw_results.json",
        "expected": 90,
        "figures": "small_files/figures",
        "expected_figures": 15,
    },
}


all_applications = set()
all_results = []
audit = []

total_executions = 0
total_figures = 0

for experiment, config in EXPERIMENTS.items():

    path = BASE / config["path"]

    assert path.is_file(), f"Missing: {path}"

    rows = json.loads(path.read_text())

    assert isinstance(rows, list)

    assert len(rows) == config["expected"], (
        f"{experiment}: unexpected execution count"
    )

    application_ids = [
        row["application_id"]
        for row in rows
    ]

    assert len(set(application_ids)) == len(rows)

    duplicates = (
        all_applications & set(application_ids)
    )

    assert not duplicates, (
        f"Duplicate applications: {duplicates}"
    )

    all_applications.update(application_ids)

    figures = sorted(
        (BASE / config["figures"]).glob("*.png")
    )

    assert len(figures) == config["expected_figures"]

    for figure in figures:

        assert figure.stat().st_size > 0

        with figure.open("rb") as f:

            assert f.read(8) == b"\x89PNG\r\n\x1a\n"

    fields = sorted({
        field
        for row in rows
        for field in row
    })

    common_fields = sorted(
        set.intersection(
            *(set(row) for row in rows)
        )
    )

    sessions = Counter(
        app.rsplit("_", 1)[0]
        for app in application_ids
    )

    audit.append({
        "experiment": experiment,
        "validated_executions": len(rows),
        "unique_applications": len(set(application_ids)),
        "generated_figures": len(figures),
        "available_fields": fields,
        "common_fields": common_fields,
        "yarn_sessions": dict(sessions),
        "source_file": config["path"],
    })

    for row in rows:

        all_results.append({
            **row,
            "experiment": experiment,
        })

    total_executions += len(rows)
    total_figures += len(figures)

    print("\n" + "=" * 80)
    print(experiment.upper())
    print("=" * 80)

    print("Executions:", len(rows))
    print("Unique applications:", len(set(application_ids)))
    print("Graphs:", len(figures))
    print("Available metric fields:", len(fields))

    print("\nMetric fields:")

    for field in fields:
        print(" -", field)

    print("\nYARN sessions:")

    for session, count in sorted(sessions.items()):
        print(f" - {session}: {count}")


assert total_executions == 225
assert len(all_applications) == 225
assert total_figures == 48

output = BASE / "consolidated"
output.mkdir(exist_ok=True)

(output / "experiment_audit.json").write_text(
    json.dumps(audit, indent=2)
)

(output / "all_benchmark_results.json").write_text(
    json.dumps(all_results, indent=2)
)

summary = {
    "experiments": len(EXPERIMENTS),
    "benchmark_executions": total_executions,
    "unique_yarn_applications": len(all_applications),
    "performance_graphs": total_figures,
    "audit_status": "PASSED",
}

(output / "project_summary.json").write_text(
    json.dumps(summary, indent=2)
)

print("\n" + "=" * 80)
print("ALL BENCHMARK ARTIFACT AUDIT CHECKS PASSED")
print("=" * 80)

print("Experiments:", len(EXPERIMENTS))
print("Benchmark executions:", total_executions)
print("Unique YARN applications:", len(all_applications))
print("Performance graphs:", total_figures)
print("Consolidated JSON files: 3")
print("Duplicate application check: PASSED")
print("PNG format validation: PASSED")
