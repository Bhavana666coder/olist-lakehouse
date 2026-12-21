import sys
import json
import time
import hashlib

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)


BASE = (
    "hdfs://namenode:8020"
    "/datalake/bench/format_comparison"
)

EXPECTED_RECORDS = 1988820
EXPECTED_EXECUTORS = 2

FORMATS = ["csv", "parquet"]

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "filtered",
    "aggregation"
]

SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),

    StructField(
        "order_purchase_timestamp",
        TimestampType(),
        True
    ),

    StructField(
        "order_approved_at",
        TimestampType(),
        True
    ),

    StructField(
        "order_delivered_carrier_date",
        TimestampType(),
        True
    ),

    StructField(
        "order_delivered_customer_date",
        TimestampType(),
        True
    ),

    StructField(
        "order_estimated_delivery_date",
        TimestampType(),
        True
    )
])

CSV_OPTIONS = {
    "header": "true",
    "nullValue": "__OLIST_NULL__",
    "emptyValue": "",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss.SSSSSS",
    "dateFormat": "yyyy-MM-dd",
    "encoding": "UTF-8",
    "mode": "FAILFAST"
}


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def executor_count(spark):

    return (
        spark.sparkContext
        ._jsc.sc()
        .getExecutorMemoryStatus()
        .size() - 1
    )


def wait_for_executors(spark):

    for attempt in range(30):

        actual = executor_count(spark)

        print(
            f"Executor check {attempt + 1}: "
            f"{actual}/{EXPECTED_EXECUTORS}"
        )

        if actual == EXPECTED_EXECUTORS:
            return actual

        time.sleep(3)

    raise RuntimeError(
        "Expected executors did not register"
    )


def read_dataset(spark, data_format):

    if data_format == "csv":

        return (
            spark.read
            .schema(SCHEMA)
            .options(**CSV_OPTIONS)
            .csv(f"{BASE}/orders_csv")
        )

    return spark.read.parquet(
        f"{BASE}/orders_parquet"
    )


def hash_summary(df, columns):

    row_hash = F.xxhash64(
        *[F.col(name) for name in columns]
    )

    return df.agg(

        F.count("*").alias("record_count"),

        F.sum(
            row_hash.cast("decimal(38,0)")
        ).alias("hash_sum"),

        F.min(row_hash).alias("minimum_hash"),

        F.max(row_hash).alias("maximum_hash")
    )


def build_query(df, workload):

    if workload == "full_scan":

        return hash_summary(
            df,
            df.columns
        )

    if workload == "column_pruning":

        return hash_summary(
            df,
            [
                "order_id",
                "order_status"
            ]
        )

    if workload == "filtered":

        filtered = df.filter(
            F.col("order_status") == "delivered"
        )

        return hash_summary(
            filtered,
            [
                "order_id",
                "customer_id"
            ]
        )

    if workload == "aggregation":

        delivery_days = F.datediff(
            F.col("order_delivered_customer_date"),
            F.col("order_purchase_timestamp")
        )

        return (

            df.groupBy("order_status")

            .agg(

                F.count("*").alias("record_count"),

                F.count(delivery_days).alias(
                    "valid_delivery_count"
                ),

                F.round(
                    F.avg(delivery_days),
                    6
                ).alias("average_delivery_days"),

                F.sum(delivery_days).alias(
                    "total_delivery_days"
                )
            )
        )

    raise ValueError(
        f"Unknown workload: {workload}"
    )


def main():

    require(
        len(sys.argv) == 4,
        "Usage: script.py FORMAT WORKLOAD TRIAL"
    )

    data_format = sys.argv[1]
    workload = sys.argv[2]
    trial = int(sys.argv[3])

    require(
        data_format in FORMATS,
        "Invalid storage format"
    )

    require(
        workload in WORKLOADS,
        "Invalid workload"
    )

    require(
        trial >= 1,
        "Invalid trial number"
    )

    spark = (

        SparkSession.builder

        .appName(
            f"OlistFormat_{data_format}_{workload}_{trial}"
        )

        .config(
            "spark.sql.shuffle.partitions",
            "50"
        )

        .config(
            "spark.sql.adaptive.enabled",
            "false"
        )

        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )

        .config(
            "spark.sql.parquet.filterPushdown",
            "true"
        )

        .config(
            "spark.sql.parquet.enableVectorizedReader",
            "true"
        )

        .config(
            "spark.sql.csv.parser.columnPruning.enabled",
            "true"
        )

        .config(
            "spark.sql.csv.filterPushdown.enabled",
            "true"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 70)
        print("OLIST FORMAT QUERY BENCHMARK")
        print("=" * 70)

        print(f"Format: {data_format}")
        print(f"Workload: {workload}")
        print(f"Trial: {trial}")

        executors_before = wait_for_executors(
            spark
        )

        df = read_dataset(
            spark,
            data_format
        )

        require(
            df.columns == SCHEMA.fieldNames(),
            "Unexpected dataset columns"
        )

        require(
            [
                f.dataType for f in df.schema.fields
            ] == [
                f.dataType for f in SCHEMA.fields
            ],
            "Unexpected dataset types"
        )

        result = build_query(
            df,
            workload
        )

        start = time.perf_counter()

        rows = result.collect()

        elapsed = time.perf_counter() - start

        canonical = [
            row.asDict(recursive=True)
            for row in rows
        ]

        canonical.sort(
            key=lambda row: json.dumps(
                row,
                sort_keys=True,
                default=str
            )
        )

        total_records = sum(
            row["record_count"]
            for row in canonical
        )

        if workload == "filtered":

            require(
                0 < total_records <= EXPECTED_RECORDS,
                "Unexpected filtered record count"
            )

        else:

            require(
                total_records == EXPECTED_RECORDS,
                "Unexpected record count"
            )

        if workload != "aggregation":

            require(
                len(rows) == 1,
                "Unexpected summary row count"
            )

        checksum = hashlib.sha256(

            json.dumps(
                canonical,
                sort_keys=True,
                default=str
            ).encode("utf-8")

        ).hexdigest()

        executors_after = executor_count(
            spark
        )

        require(
            executors_after == EXPECTED_EXECUTORS,
            "Unexpected final executor count"
        )

        print("\nQUERY RESULTS")

        print(
            json.dumps(
                canonical,
                indent=2,
                default=str
            )
        )

        print("\nPHYSICAL EXECUTION PLAN")

        result.explain(mode="formatted")

        metrics = {
            "application_id": (
                spark.sparkContext.applicationId
            ),

            "format": data_format,
            "workload": workload,
            "trial": trial,

            "executors_before": executors_before,
            "executors_after": executors_after,

            "executor_memory": (
                spark.sparkContext.getConf().get(
                    "spark.executor.memory"
                )
            ),

            "executor_cores": (
                spark.sparkContext.getConf().get(
                    "spark.executor.cores"
                )
            ),

            "shuffle_partitions": 50,
            "aqe_enabled": False,

            "result_rows": len(rows),
            "total_records": total_records,

            "execution_time_seconds": round(
                elapsed, 4
            ),

            "result_checksum": checksum
        }

        print("\nBENCHMARK METRICS")

        print(
            json.dumps(
                metrics,
                indent=2
            )
        )

        print(
            "FORMAT_BENCHMARK_JSON:",
            json.dumps(metrics)
        )

        print(
            "\nFORMAT QUERY BENCHMARK COMPLETED"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
