#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

BASE="benchmarks/small_files"
LOG_DIR="$BASE/logs"
ARCHIVE_DIR="$BASE/archive"
VALIDATOR="$BASE/validate_run.py"

mkdir -p "$LOG_DIR" "$ARCHIVE_DIR"

START_TRIAL="${START_TRIAL:-2}"
END_TRIAL="${END_TRIAL:-5}"

LAYOUTS=(
    files_200
    files_100
    files_50
    files_8
    files_2
    files_1
)

WORKLOADS=(
    full_scan
    column_pruning
    aggregation
)

if ! [[ "$START_TRIAL" =~ ^[1-5]$ &&
        "$END_TRIAL" =~ ^[1-5]$ ]]; then

    echo "Trial numbers must be between 1 and 5"
    exit 1

fi

if (( START_TRIAL > END_TRIAL )); then

    echo "START_TRIAL cannot exceed END_TRIAL"
    exit 1

fi

completed=0
skipped=0

echo "=================================================="
echo "AUTOMATED SMALL-FILE BENCHMARK"
echo "=================================================="
echo "Starting trial: $START_TRIAL"
echo "Ending trial:   $END_TRIAL"

for ((trial=START_TRIAL; trial<=END_TRIAL; trial++))
do

    echo ""
    echo "=================================================="
    echo "STARTING TRIAL $trial"
    echo "=================================================="

    for ((w=0; w<3; w++))
    do

        workload_index=$(( (w + trial - 1) % 3 ))
        workload="${WORKLOADS[$workload_index]}"

        for ((i=0; i<6; i++))
        do

            if (( trial % 2 == 0 )); then

                layout_index=$(( (5 - i + trial - 1) % 6 ))

            else

                layout_index=$(( (i + trial - 1) % 6 ))

            fi

            layout="${LAYOUTS[$layout_index]}"

            log="$LOG_DIR/${layout}_${workload}_trial_${trial}.log"

            echo ""
            echo "--------------------------------------------------"
            echo "Trial:    $trial"
            echo "Layout:   $layout"
            echo "Workload: $workload"
            echo "--------------------------------------------------"

            if [[ -f "$log" ]]; then

                if python3 "$VALIDATOR" \
                    "$log" "$layout" "$workload" "$trial"
                then

                    echo "Existing valid run - skipping"

                    skipped=$((skipped + 1))

                    continue

                else

                    archive="$ARCHIVE_DIR/$(basename "$log").$(date +%s%N)"

                    mv "$log" "$archive"

                    echo "Invalid log archived: $archive"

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
              /app/src/24_small_file_query_benchmark.py \
              "$layout" "$workload" "$trial" \
              2>&1 | tee "$log"

            python3 "$VALIDATOR" \
                "$log" "$layout" "$workload" "$trial"

            completed=$((completed + 1))

            echo "Successfully completed: $completed"
            echo "Previously valid runs:  $skipped"

            sleep 10

        done

    done

    echo "TRIAL $trial COMPLETED"

done

expected=$(( (END_TRIAL - START_TRIAL + 1) * 18 ))

if (( completed + skipped != expected )); then

    echo "Unexpected benchmark execution count"
    exit 1

fi

echo ""
echo "=================================================="
echo "ALL REQUESTED SMALL-FILE BENCHMARKS COMPLETED"
echo "=================================================="
echo "New executions:     $completed"
echo "Skipped valid runs: $skipped"
echo "Total validated:    $((completed + skipped))"
echo "Expected:           $expected"
