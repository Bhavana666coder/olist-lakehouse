import hashlib
import json
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE = (
    "hdfs://namenode:8020"
    "/datalake/bench/partition_comparison"
)

PATHS = {
    "unpartitioned": f"{BASE}/orders_unpartitioned",
    "partitioned": f"{BASE}/orders_partitioned"
}

WORKLOADS = {
    "full_scan": None,
    "high_selectivity": ["delivered"],
    "medium_selectivity": [
        "shipped",
        "canceled",
        "unavailable"
    ],
    "low_selectivity": ["canceled"],
    "very_low_selectivity": ["approved"]
}

EXPECTED_COUNTS = {
    "full_scan": 1988820,
    "high_selectivity": 1929560,
    "medium_selectivity": 46820,
    "low_selectivity": 12500,
    "very_low_selectivity": 40
}

TOTAL_RECORDS = 1988820

EXPECTED_EXECUTORS = 2

COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]


# -------------------------------------------
# 1. Read command-line arguments
# -------------------------------------------

if len(sys.argv) != 4:

    raise SystemExit(
        "Usage: 22_partition_query_benchmark.py "
        "LAYOUT WORKLOAD TRIAL"
    )

layout = sys.argv[1]

workload = sys.argv[2]

trial = int(sys.argv[3])

assert layout in PATHS

assert workload in WORKLOADS

assert 1 <= trial <= 5


# -------------------------------------------
# 2. Initialize Spark
# -------------------------------------------

spark = (
    SparkSession.builder
    .appName(
        f"OlistPartition_{layout}_{workload}_{trial}"
    )
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.filterPushdown", "true")
    .config(
        "spark.sql.parquet.enableVectorizedReader",
        "true"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

sc = spark.sparkContext


# -------------------------------------------
# 3. Verify executor resources
# -------------------------------------------

def executor_count():

    return (
        sc._jsc.sc()
        .getExecutorMemoryStatus()
        .size() - 1
    )


def wait_for_executors():

    for attempt in range(100):

        count = executor_count()

        print(
            f"Executor check {attempt + 1}: "
            f"{count} registered"
        )

        if count == EXPECTED_EXECUTORS:

            return count

        time.sleep(3)

    raise RuntimeError(
        "Expected two registered executors"
    )


# -------------------------------------------
# 4. Extract Spark physical-plan metrics
# -------------------------------------------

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

                metrics[key] = int(
                    metric.value()
                )

            scans.append({
                "node_name": name,
                "metrics": metrics
            })

        children = node.children().iterator()

        while children.hasNext():

            visit(children.next())

    visit(plan)

    return scans


# -------------------------------------------
# 5. Execute the benchmark
# -------------------------------------------

try:

    executors_before = wait_for_executors()

    print("\nBENCHMARK CONFIGURATION")

    print("Layout:", layout)

    print("Workload:", workload)

    print("Trial:", trial)

    print("Source:", PATHS[layout])

    df = spark.read.parquet(
        PATHS[layout]
    )

    assert set(df.columns) == set(COLUMNS)

    statuses = WORKLOADS[workload]

    start = time.perf_counter()

    # Apply the requested filter.

    if statuses is not None:

        df = df.filter(
            F.col("order_status").isin(statuses)
        )

    # Force evaluation of all eight logical columns.

    row_hash = F.xxhash64(
        *[F.col(c) for c in COLUMNS]
    )

    delivery_days = F.datediff(
        F.col("order_delivered_customer_date"),
        F.col("order_purchase_timestamp")
    )

    query = df.select(
        row_hash.alias("row_hash"),
        delivery_days.alias("delivery_days")
    ).agg(
        F.count("*").alias("record_count"),

        F.sum(
            F.col("row_hash").cast(
                "decimal(38,0)"
            )
        ).alias("hash_sum"),

        F.min("row_hash").alias("hash_min"),

        F.max("row_hash").alias("hash_max"),

        F.count(
            "delivery_days"
        ).alias("valid_delivery_count"),

        F.sum(
            "delivery_days"
        ).alias("total_delivery_days")
    )

    rows = query.collect()

    execution_seconds = (
        time.perf_counter() - start
    )

    assert len(rows) == 1

    result = rows[0].asDict()

    assert (
        result["record_count"]
        == EXPECTED_COUNTS[workload]
    ), result

    canonical = json.dumps(
        result,
        sort_keys=True,
        default=str
    )

    checksum = hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()

    executors_after = executor_count()

    assert executors_after == EXPECTED_EXECUTORS

    # ---------------------------------------
    # 6. Print analytical results
    # ---------------------------------------

    print("\nQUERY RESULTS")

    print(
        json.dumps(
            result,
            indent=2,
            default=str
        )
    )

    # ---------------------------------------
    # 7. Inspect the executed physical plan
    # ---------------------------------------

    print("\nPHYSICAL EXECUTION PLAN")

    query.explain(mode="formatted")

    plan = (
        query._jdf.queryExecution()
        .executedPlan()
    )

    scan_metrics = []

    try:

        scan_metrics = extract_scan_metrics(
            plan
        )

    except Exception as exc:

        print(
            "Scan metric extraction unavailable:",
            str(exc)
        )

    print("\nSPARK FILE SCAN METRICS")

    print(
        json.dumps(
            scan_metrics,
            indent=2
        )
    )

    # ---------------------------------------
    # 8. Extract available file-scan counters
    # ---------------------------------------

    file_counts = [
        scan["metrics"]["numFiles"]
        for scan in scan_metrics
        if "numFiles" in scan["metrics"]
    ]

    file_sizes = [
        scan["metrics"]["filesSize"]
        for scan in scan_metrics
        if "filesSize" in scan["metrics"]
    ]

    partition_counts = [
        scan["metrics"]["numPartitions"]
        for scan in scan_metrics
        if "numPartitions" in scan["metrics"]
    ]

    selected_files = (
        sum(file_counts)
        if file_counts
        else None
    )

    selected_file_bytes = (
        sum(file_sizes)
        if file_sizes
        else None
    )

    selected_partitions = (
        sum(partition_counts)
        if partition_counts
        else None
    )

    # ---------------------------------------
    # 9. Generate structured benchmark metrics
    # ---------------------------------------

    metrics = {
        "application_id": sc.applicationId,

        "layout": layout,

        "workload": workload,

        "trial": trial,

        "filter_statuses": statuses,

        "executors_before": executors_before,

        "executors_after": executors_after,

        "executor_memory": sc.getConf().get(
            "spark.executor.memory",
            "unknown"
        ),

        "executor_cores": sc.getConf().get(
            "spark.executor.cores",
            "unknown"
        ),

        "shuffle_partitions": int(
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            )
        ),

        "aqe_enabled": (
            spark.conf.get(
                "spark.sql.adaptive.enabled"
            ).lower() == "true"
        ),

        "total_records": result["record_count"],

        "selectivity_pct": round(
            result["record_count"]
            / TOTAL_RECORDS * 100,
            6
        ),

        "result_rows": len(rows),

        "execution_time_seconds": round(
            execution_seconds,
            4
        ),

        "result_checksum": checksum,

        "selected_files": selected_files,

        "selected_file_bytes": selected_file_bytes,

        "selected_partitions": selected_partitions,

        "scan_metrics": scan_metrics
    }

    print(
        "\nPARTITION_BENCHMARK_JSON:",
        json.dumps(metrics)
    )

    print(
        "\nPARTITION QUERY BENCHMARK COMPLETED"
    )

finally:

    spark.stop()
