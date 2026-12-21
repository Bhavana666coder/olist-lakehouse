#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p benchmarks/recovery_logs

EXPECTED_CHECKSUM="62af2afd95dd058b1b10bd3511b872b758916ade3a0d0940abcfe561752ba254"

run_benchmark() {

    local name="$1"
    local partitions="$2"
    local broadcast="$3"
    local aqe="$4"
    local trial="$5"

    local logfile="benchmarks/recovery_logs/${name}_trial_${trial}.log"

    if [[ -f "$logfile" ]] &&
       grep -q '^BENCHMARK_JSON:' "$logfile" &&
       grep -Fxq "result_checksum: $EXPECTED_CHECKSUM" "$logfile"; then

        echo "Skipping completed benchmark: $name trial $trial"
        return
    fi

    echo ""
    echo "========================================"
    echo "Configuration: $name"
    echo "Trial: $trial"
    echo "Shuffle partitions: $partitions"
    echo "Broadcast: $broadcast"
    echo "AQE: $aqe"
    echo "========================================"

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
      /app/src/09_benchmark.py \
      "$partitions" "$broadcast" "$aqe" "$trial" \
      2>&1 | tee "$logfile"

    if ! grep -q '^BENCHMARK_JSON:' "$logfile"; then
        echo "ERROR: Benchmark metrics missing."
        exit 1
    fi

    if ! grep -Fxq "result_checksum: $EXPECTED_CHECKSUM" "$logfile"; then
        echo "ERROR: Result checksum mismatch."
        exit 1
    fi

    echo "SUCCESS: $name trial $trial"

    sleep 10
}

configs=(
    "baseline 200 false false"
    "reduced_shuffle 50 false false"
    "broadcast 50 true false"
    "aqe 50 false true"
    "combined 50 true true"
)

START_TRIAL="${1:-2}"
END_TRIAL="${2:-5}"

for ((trial=START_TRIAL; trial<=END_TRIAL; trial++)); do

    for ((i=0; i<5; i++)); do

        index=$(( (i + trial - 1) % 5 ))

        read -r name partitions broadcast aqe \
            <<< "${configs[$index]}"

        run_benchmark \
            "$name" \
            "$partitions" \
            "$broadcast" \
            "$aqe" \
            "$trial"

    done

done

echo ""
echo "========================================"
echo "ALL REQUESTED BENCHMARKS COMPLETED"
echo "========================================"
