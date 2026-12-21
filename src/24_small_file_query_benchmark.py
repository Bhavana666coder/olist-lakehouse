import hashlib
import json
import math
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE = (
    "hdfs://namenode:8020"
    "/datalake/bench/small_file_comparison"
)

EXPECTED_RECORDS = 1988820
EXPECTED_EXECUTORS = 2

LAYOUTS = {
    "files_200": {
        "files": 200,
        "bytes": 217903263,
    },
    "files_100": {
        "files": 100,
        "bytes": 209937346,
    },
    "files_50": {
        "files": 50,
        "bytes": 194093604,
    },
    "files_8": {
        "files": 8,
        "bytes": 106544839,
    },
    "files_2": {
        "files": 2,
        "bytes": 43918610,
    },
    "files_1": {
        "files": 1,
        "bytes": 31147257,
    },
}

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "aggregation",
]

COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


require(
    len(sys.argv) == 4,
    "Usage: script.py LAYOUT WORKLOAD TRIAL"
)

layout = sys.argv[1]
workload = sys.argv[2]
trial = int(sys.argv[3])

require(layout in LAYOUTS, "Invalid layout")
require(workload in WORKLOADS, "Invalid workload")
require(1 <= trial <= 5, "Invalid trial")


spark = (
    SparkSession.builder
    .appName(
        f"OlistSmallFiles_{layout}_{workload}_{trial}"
    )
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.filterPushdown", "true")
    .config(
        "spark.sql.parquet.enableVectorizedReader",
        "true"
    )
    .config(
        "spark.sql.files.maxPartitionBytes",
        str(128 * 1024**2)
    )
    .config(
        "spark.sql.files.openCostInBytes",
        str(4 * 1024**2)
    )
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")


def executor_count():

    return int(
        sc._jsc.sc()
        .getExecutorMemoryStatus()
        .size()
    ) - 1


def wait_for_executors():

    print("\nWAITING FOR EXECUTORS")

    for attempt in range(100):

        count = executor_count()

        print(
            f"Attempt {attempt + 1}/100: "
            f"{count} registered executors"
        )

        if count == EXPECTED_EXECUTORS:
            return count

        time.sleep(3)

    raise RuntimeError(
        "Expected two registered executors"
    )


def hash_summary(df, columns):

    return (
        df.select(
            F.xxhash64(
                *[F.col(c) for c in columns]
            ).alias("row_hash")
        )
        .agg(
            F.count("*").alias("record_count"),
            F.sum(
                F.col("row_hash").cast("decimal(38,0)")
            ).alias("hash_sum"),
            F.min("row_hash").alias("min_hash"),
            F.max("row_hash").alias("max_hash"),
        )
    )


def extract_scan_metrics(plan):

    scans = []

    def visit(node):

        name = str(node.nodeName())

        if "scan" in name.lower():

            metrics = {}

            iterator = node.metrics().iterator()

            while iterator.hasNext():

                entry = iterator.next()

                key = str(entry._1())
                metric = entry._2()

                metrics[key] = int(metric.value())

            input_partitions = None

            try:

                input_partitions = int(
                    node.inputRDD().getNumPartitions()
                )

            except Exception:

                pass

            scans.append({
                "node_name": name,
                "metrics": metrics,
                "input_scan_partitions":
                    input_partitions,
            })

        children = node.children().iterator()

        while children.hasNext():
            visit(children.next())

    visit(plan)

    return scans


def sum_metric(scans, key):

    values = [
        row["metrics"][key]
        for row in scans
        if key in row["metrics"]
    ]

    return sum(values) if values else None


try:

    print("=" * 70)
    print("SMALL-FILE QUERY BENCHMARK")
    print("=" * 70)

    print(f"Application ID: {sc.applicationId}")
    print(f"Layout:         {layout}")
    print(f"Workload:       {workload}")
    print(f"Trial:          {trial}")

    executors_before = wait_for_executors()

    path = f"{BASE}/{layout}"

    orders = spark.read.parquet(path)

    require(
        set(orders.columns) == set(COLUMNS),
        "Unexpected dataset columns"
    )

    orders = orders.select(*COLUMNS)

    # ----------------------------------------
    # Construct and execute query
    # ----------------------------------------

    start = time.perf_counter()

    if workload == "full_scan":

        result = hash_summary(
            orders,
            COLUMNS
        )

    elif workload == "column_pruning":

        result = hash_summary(
            orders,
            ["order_id", "order_status"]
        )

    elif workload == "aggregation":

        delivery_days = F.datediff(
            F.col("order_delivered_customer_date"),
            F.col("order_purchase_timestamp")
        )

        result = (
            orders
            .withColumn(
                "delivery_days",
                delivery_days
            )
            .groupBy("order_status")
            .agg(
                F.count("*").alias("record_count"),
                F.count("delivery_days").alias(
                    "valid_delivery_count"
                ),
                F.round(
                    F.avg("delivery_days"), 6
                ).alias("avg_delivery_days"),
                F.sum("delivery_days").alias(
                    "total_delivery_days"
                ),
            )
        )

    rows = result.collect()

    execution_time = time.perf_counter() - start

    require(
        math.isfinite(execution_time)
        and execution_time > 0,
        "Invalid execution time"
    )

    # ----------------------------------------
    # Validate query results
    # ----------------------------------------

    canonical = [
        row.asDict(recursive=True)
        for row in rows
    ]

    canonical = sorted(
        canonical,
        key=lambda row: json.dumps(
            row,
            sort_keys=True,
            default=str
        )
    )

    checksum = hashlib.sha256(
        json.dumps(
            canonical,
            sort_keys=True,
            default=str
        ).encode("utf-8")
    ).hexdigest()

    total_records = sum(
        int(row["record_count"])
        for row in canonical
    )

    require(
        total_records == EXPECTED_RECORDS,
        "Unexpected record count"
    )

    expected_result_rows = (
        8 if workload == "aggregation" else 1
    )

    require(
        len(canonical) == expected_result_rows,
        "Unexpected number of result rows"
    )

    executors_after = executor_count()

    require(
        executors_after == EXPECTED_EXECUTORS,
        "Unexpected executor count after query"
    )

    print("\nQUERY RESULTS")

    for row in canonical:
        print(row)

    # ----------------------------------------
    # Physical execution plan
    # ----------------------------------------

    print("\nPHYSICAL EXECUTION PLAN")

    result.explain(mode="formatted")

    plan = (
        result._jdf
        .queryExecution()
        .executedPlan()
    )

    scan_metrics = extract_scan_metrics(plan)

    require(
        len(scan_metrics) > 0,
        "No scan metrics found"
    )

    selected_files = sum_metric(
        scan_metrics,
        "numFiles"
    )

    selected_file_bytes = sum_metric(
        scan_metrics,
        "filesSize"
    )

    scan_output_rows = sum_metric(
        scan_metrics,
        "numOutputRows"
    )

    scan_time_ms = sum_metric(
        scan_metrics,
        "scanTime"
    )

    metadata_time_ms = sum_metric(
        scan_metrics,
        "metadataTime"
    )

    input_partition_values = [
        row["input_scan_partitions"]
        for row in scan_metrics
        if row["input_scan_partitions"] is not None
    ]

    input_scan_partitions = (
        sum(input_partition_values)
        if input_partition_values
        else None
    )

    require(
        selected_files == LAYOUTS[layout]["files"],
        f"Unexpected selected file count: {selected_files}"
    )

    require(
        selected_file_bytes == LAYOUTS[layout]["bytes"],
        "Unexpected selected file bytes"
    )

    require(
        scan_output_rows == EXPECTED_RECORDS,
        f"Unexpected scan output rows: {scan_output_rows}"
    )

    print("\nSCAN METRICS")

    for row in scan_metrics:
        print(json.dumps(row, indent=2))

    # ----------------------------------------
    # Machine-readable benchmark report
    # ----------------------------------------

    report = {
        "application_id": sc.applicationId,
        "layout": layout,
        "workload": workload,
        "trial": trial,
        "spark_version": spark.version,
        "executors_before": executors_before,
        "executors_after": executors_after,
        "executor_memory": sc.getConf().get(
            "spark.executor.memory", "unknown"
        ),
        "executor_cores": sc.getConf().get(
            "spark.executor.cores", "unknown"
        ),
        "shuffle_partitions": 50,
        "aqe_enabled": False,
        "max_partition_bytes": 128 * 1024**2,
        "open_cost_bytes": 4 * 1024**2,
        "total_records": total_records,
        "result_rows": len(canonical),
        "result_checksum": checksum,
        "execution_time_seconds": round(
            execution_time, 4
        ),
        "selected_files": selected_files,
        "selected_file_bytes": selected_file_bytes,
        "scan_output_rows": scan_output_rows,
        "input_scan_partitions": input_scan_partitions,
        "scan_time_ms": scan_time_ms,
        "metadata_time_ms": metadata_time_ms,
        "scan_metrics": scan_metrics,
    }

    print("\n" + "=" * 70)
    print("BENCHMARK SUMMARY")
    print("=" * 70)

    for key, value in report.items():

        if key != "scan_metrics":
            print(f"{key:28s}: {value}")

    print(
        "\nSMALL_FILE_BENCHMARK_JSON: "
        + json.dumps(report, sort_keys=True)
    )

    print("\nSMALL-FILE QUERY BENCHMARK COMPLETED")

finally:

    spark.stop()
