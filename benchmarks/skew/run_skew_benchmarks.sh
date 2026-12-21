#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

LOG_DIR="benchmarks/skew/join_logs"

mkdir -p "$LOG_DIR"

EXPECTED_CHECKSUM="aca9d3f02f6543c90df24f68046390a7773c0f0bfec90b367490b79a82d75daa"

START_TRIAL="${1:-2}"
END_TRIAL="${2:-5}"

MODES=(
    baseline
    aqe
    salted
    broadcast
)


# ==========================================
# Validate trial range
# ==========================================

if [[ ! "$START_TRIAL" =~ ^[1-5]$ ]] ||
   [[ ! "$END_TRIAL" =~ ^[1-5]$ ]] ||
   (( START_TRIAL > END_TRIAL )); then

    echo "Invalid trial range."
    echo "Usage: $0 START_TRIAL END_TRIAL"
    exit 1
fi


# ==========================================
# Validate benchmark log
# ==========================================

validate_log() {

    local logfile="$1"
    local mode="$2"
    local trial="$3"

    python3 - \
        "$logfile" \
        "$mode" \
        "$trial" \
        "$EXPECTED_CHECKSUM" <<'PY'

import sys
import json
import math
from pathlib import Path

logfile = Path(sys.argv[1])
mode = sys.argv[2]
trial = int(sys.argv[3])
checksum = sys.argv[4]

if not logfile.exists():
    sys.exit(1)

content = logfile.read_text(
    encoding="utf-8",
    errors="replace"
)

prefix = "SKEW_BENCHMARK_JSON:"

records = [
    line[len(prefix):].strip()
    for line in content.splitlines()
    if line.startswith(prefix)
]

if len(records) != 1:
    sys.exit(1)

try:
    metrics = json.loads(records[0])
except json.JSONDecodeError:
    sys.exit(1)

checks = [
    metrics.get("mode") == mode,
    metrics.get("trial") == trial,
    metrics.get("aqe_enabled") == (mode == "aqe"),
    metrics.get("shuffle_partitions") == 50,
    metrics.get("executors_before") == 2,
    metrics.get("executors_after") == 2,
    metrics.get("executor_memory") == "1g",
    metrics.get("executor_cores") == "1",
    metrics.get("result_rows") == 27,
    metrics.get("total_records") == 1988820,
    metrics.get("result_checksum") == checksum,
    "SKEW JOIN BENCHMARK COMPLETED" in content
]

runtime = metrics.get("execution_time_seconds")

checks.append(
    isinstance(runtime, (int, float))
    and math.isfinite(runtime)
    and runtime > 0
)

if not all(checks):
    sys.exit(1)

print(
    f"VALIDATED: {mode}, "
    f"trial {trial}, "
    f"runtime {runtime}s"
)

PY

}


# ==========================================
# Execute individual benchmark
# ==========================================

run_benchmark() {

    local mode="$1"
    local trial="$2"

    local logfile="${LOG_DIR}/${mode}_trial_${trial}.log"

    echo
    echo "================================================"
    echo "MODE: $mode"
    echo "TRIAL: $trial"
    echo "================================================"

    if validate_log "$logfile" "$mode" "$trial"; then

        echo "Valid benchmark already exists."
        echo "Skipping execution."

        return 0
    fi

    if [[ -f "$logfile" ]]; then

        local timestamp

        timestamp="$(date +%Y%m%d_%H%M%S_%N)"

        mv "$logfile" \
           "${logfile}.failed_${timestamp}"

        echo "Previous invalid log preserved."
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
        /app/src/18_skew_join_benchmark.py \
        "$mode" "$trial" \
        2>&1 | tee "$logfile"

    if ! validate_log "$logfile" "$mode" "$trial"; then

        echo "ERROR: Benchmark validation failed."
        exit 1
    fi

    echo "BENCHMARK PASSED: $mode trial $trial"

    echo "Waiting 10 seconds before next benchmark..."

    sleep 10

}


# ==========================================
# Rotating benchmark order
# ==========================================

for ((trial=START_TRIAL; trial<=END_TRIAL; trial++)); do

    echo
    echo "################################################"
    echo "STARTING BENCHMARK ROUND $trial"
    echo "################################################"

    for ((i=0; i<4; i++)); do

        index=$(( (i + trial - 1) % 4 ))

        mode="${MODES[$index]}"

        run_benchmark "$mode" "$trial"

    done

    echo
    echo "ROUND $trial COMPLETED SUCCESSFULLY"

done


echo
echo "================================================"
echo "ALL REQUESTED SKEW BENCHMARKS COMPLETED"
echo "================================================"
