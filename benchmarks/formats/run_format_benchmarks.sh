#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

LOG_DIR="benchmarks/formats/logs"

mkdir -p "$LOG_DIR"

START_TRIAL="${1:-2}"
END_TRIAL="${2:-5}"

WORKLOADS=(
    full_scan
    column_pruning
    filtered
    aggregation
)

if [[ ! "$START_TRIAL" =~ ^[1-5]$ ]] ||
   [[ ! "$END_TRIAL" =~ ^[1-5]$ ]] ||
   (( START_TRIAL > END_TRIAL )); then

    echo "Usage: $0 START_TRIAL END_TRIAL"
    exit 1
fi


validate_log() {

    local logfile="$1"
    local format="$2"
    local workload="$3"
    local trial="$4"

    python3 - "$logfile" "$format" "$workload" "$trial" <<'PY'
import sys
import json
import math
from pathlib import Path

path = Path(sys.argv[1])
expected_format = sys.argv[2]
expected_workload = sys.argv[3]
expected_trial = int(sys.argv[4])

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

content = path.read_text()

matches = [
    line.split(":", 1)[1].strip()
    for line in content.splitlines()
    if line.startswith("FORMAT_BENCHMARK_JSON:")
]

assert len(matches) == 1, "Invalid JSON count"

record = json.loads(matches[0])

assert record["format"] == expected_format
assert record["workload"] == expected_workload
assert record["trial"] == expected_trial

assert record["executors_before"] == 2
assert record["executors_after"] == 2
assert record["executor_memory"] == "1g"
assert record["executor_cores"] == "1"

assert record["shuffle_partitions"] == 50
assert record["aqe_enabled"] is False

expected_count = (
    1929560
    if expected_workload == "filtered"
    else 1988820
)

expected_groups = (
    8
    if expected_workload == "aggregation"
    else 1
)

assert record["total_records"] == expected_count
assert record["result_rows"] == expected_groups

assert (
    record["result_checksum"]
    == CHECKSUMS[expected_workload]
), "CHECKSUM MISMATCH"

runtime = record["execution_time_seconds"]

assert math.isfinite(runtime)
assert runtime > 0

assert (
    "FORMAT QUERY BENCHMARK COMPLETED"
    in content
), "Missing completion marker"

print(
    f"VALIDATED: "
    f"{expected_format} | "
    f"{expected_workload} | "
    f"trial {expected_trial} | "
    f"{runtime:.4f}s"
)

PY
}


run_benchmark() {

    local format="$1"
    local workload="$2"
    local trial="$3"

    local logfile="${LOG_DIR}/${format}_${workload}_trial_${trial}.log"

    echo
    echo "=================================================="
    echo "FORMAT:   $format"
    echo "WORKLOAD: $workload"
    echo "TRIAL:    $trial"
    echo "=================================================="

    if [[ -f "$logfile" ]]; then

        if validate_log \
            "$logfile" \
            "$format" \
            "$workload" \
            "$trial"; then

            echo "Existing valid result. Skipping."
            return 0

        else

            local archived="${logfile}.failed_$(date +%Y%m%d_%H%M%S_%N)"

            mv "$logfile" "$archived"

            echo "Previous invalid log preserved:"
            echo "$archived"

        fi
    fi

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
      /app/src/20_format_query_benchmark.py \
      "$format" "$workload" "$trial" \
      2>&1 | tee "$logfile"

    validate_log \
        "$logfile" \
        "$format" \
        "$workload" \
        "$trial"

    echo "Waiting 10 seconds before next benchmark..."

    sleep 10
}


for ((trial=START_TRIAL; trial<=END_TRIAL; trial++)); do

    echo
    echo "##################################################"
    echo "STARTING FORMAT BENCHMARK ROUND $trial"
    echo "##################################################"

    for ((i=0; i<4; i++)); do

        index=$(( (i + trial - 1) % 4 ))

        workload="${WORKLOADS[$index]}"

        if (( trial % 2 == 0 )); then

            run_benchmark parquet "$workload" "$trial"
            run_benchmark csv "$workload" "$trial"

        else

            run_benchmark csv "$workload" "$trial"
            run_benchmark parquet "$workload" "$trial"

        fi

    done

    echo
    echo "ROUND $trial COMPLETED SUCCESSFULLY"

done

echo
echo "=================================================="
echo "ALL REQUESTED FORMAT BENCHMARKS COMPLETED"
echo "=================================================="
