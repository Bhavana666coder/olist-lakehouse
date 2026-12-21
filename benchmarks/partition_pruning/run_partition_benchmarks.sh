#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

LOG_DIR="benchmarks/partition_pruning/logs"

mkdir -p "$LOG_DIR/archive"

START_TRIAL="${START_TRIAL:-2}"
END_TRIAL="${END_TRIAL:-5}"

workloads=(
    full_scan
    high_selectivity
    medium_selectivity
    low_selectivity
    very_low_selectivity
)

validate_log() {
    python3 - "$1" "$2" "$3" "$4" <<'PY'
import json
import math
import sys
from pathlib import Path

path, layout, workload, trial = sys.argv[1:]
trial = int(trial)

expected_counts = {
    "full_scan": 1988820,
    "high_selectivity": 1929560,
    "medium_selectivity": 46820,
    "low_selectivity": 12500,
    "very_low_selectivity": 40,
}

expected_checksums = {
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

expected_partitioned_files = {
    "full_scan": 64,
    "high_selectivity": 8,
    "medium_selectivity": 24,
    "low_selectivity": 8,
    "very_low_selectivity": 8,
}

expected_partitioned_bytes = {
    "full_scan": 106319319,
    "high_selectivity": 103439692,
    "medium_selectivity": 2245349,
    "low_selectivity": 573990,
    "very_low_selectivity": 20283,
}

expected_partitions = {
    "full_scan": 8,
    "high_selectivity": 1,
    "medium_selectivity": 3,
    "low_selectivity": 1,
    "very_low_selectivity": 1,
}

try:
    content = Path(path).read_text()

    results = [
        json.loads(line.split(":", 1)[1].strip())
        for line in content.splitlines()
        if line.startswith("PARTITION_BENCHMARK_JSON:")
    ]

    assert len(results) == 1, "Expected exactly one result"

    result = results[0]

    assert result["layout"] == layout
    assert result["workload"] == workload
    assert result["trial"] == trial

    assert result["executors_before"] == 2
    assert result["executors_after"] == 2
    assert result["executor_memory"] == "1g"
    assert str(result["executor_cores"]) == "1"
    assert result["shuffle_partitions"] == 50
    assert result["aqe_enabled"] is False

    assert result["total_records"] == expected_counts[workload]
    assert result["result_rows"] == 1

    assert (
        result["result_checksum"]
        == expected_checksums[workload]
    ), "Checksum mismatch"

    runtime = result["execution_time_seconds"]

    assert math.isfinite(runtime)
    assert runtime > 0

    if layout == "partitioned":
        assert (
            result["selected_files"]
            == expected_partitioned_files[workload]
        )

        assert (
            result["selected_file_bytes"]
            == expected_partitioned_bytes[workload]
        )

        assert (
            result["selected_partitions"]
            == expected_partitions[workload]
        )

    else:
        assert result["selected_files"] == 8
        assert result["selected_file_bytes"] == 106560838

    assert "PARTITION QUERY BENCHMARK COMPLETED" in content

    print(
        f"VALIDATED: {layout} | {workload} | "
        f"trial={trial} | runtime={runtime:.4f}s"
    )

except Exception as exc:
    print(f"VALIDATION FAILED: {path}: {exc}")
    sys.exit(1)
PY
}

run_benchmark() {
    local layout="$1"
    local workload="$2"
    local trial="$3"

    local log_file="$LOG_DIR/${layout}_${workload}_trial_${trial}.log"

    if [[ -f "$log_file" ]]; then

        if validate_log "$log_file" "$layout" "$workload" "$trial"; then
            echo "SKIPPING: Existing valid benchmark"
            return 0
        fi

        mv "$log_file" \
            "$LOG_DIR/archive/$(basename "$log_file").$(date +%s)"

    fi

    echo
    echo "=========================================="
    echo "Layout:   $layout"
    echo "Workload: $workload"
    echo "Trial:    $trial"
    echo "=========================================="

    docker exec \
        -e HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
        -e YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
        spark-client \
        /opt/spark/bin/spark-submit \
        --master yarn \
        --deploy-mode client \
        --driver-memory 1g \
        --executor-memory 1g \
        --executor-cores 1 \
        --num-executors 2 \
        --conf spark.dynamicAllocation.enabled=false \
        --conf spark.ui.enabled=false \
        /app/src/22_partition_query_benchmark.py \
        "$layout" "$workload" "$trial" \
        2>&1 | tee "$log_file"

    validate_log "$log_file" "$layout" "$workload" "$trial"

    echo "Cooling down for 10 seconds..."
    sleep 10
}

echo "PARTITION PRUNING BENCHMARK RUNNER"
echo "Starting trial: $START_TRIAL"
echo "Ending trial:   $END_TRIAL"

for ((trial=START_TRIAL; trial<=END_TRIAL; trial++)); do

    echo
    echo "========== TRIAL $trial =========="

    for ((i=0; i<5; i++)); do

        index=$(( (i + trial - 1) % 5 ))
        workload="${workloads[$index]}"

        if (( trial % 2 == 0 )); then

            run_benchmark partitioned "$workload" "$trial"
            run_benchmark unpartitioned "$workload" "$trial"

        else

            run_benchmark unpartitioned "$workload" "$trial"
            run_benchmark partitioned "$workload" "$trial"

        fi

    done

    echo "TRIAL $trial COMPLETED"

done

echo
echo "ALL REQUESTED PARTITION BENCHMARKS COMPLETED"
