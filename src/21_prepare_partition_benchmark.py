import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SOURCE = (
    "hdfs://namenode:8020"
    "/datalake/bench/orders_scaled"
)

BASE = (
    "hdfs://namenode:8020"
    "/datalake/bench/partition_comparison"
)

UNPARTITIONED = f"{BASE}/orders_unpartitioned"

PARTITIONED = f"{BASE}/orders_partitioned"

EXPECTED_RECORDS = 1988820

OUTPUT_PARTITIONS = 8

EXPECTED_EXECUTORS = 2

EXPECTED_STATUS_COUNTS = {
    "approved": 40,
    "canceled": 12500,
    "created": 100,
    "delivered": 1929560,
    "invoiced": 6280,
    "processing": 6020,
    "shipped": 22140,
    "unavailable": 12180
}


spark = (
    SparkSession.builder
    .appName("OlistPartitionBenchmarkPreparation")
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

sc = spark.sparkContext


# -------------------------------------------
# 1. Verify executor resources
# -------------------------------------------

def executor_count():

    return (
        sc._jsc.sc()
        .getExecutorMemoryStatus()
        .size() - 1
    )


def wait_for_executors():

    for attempt in range(30):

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
# 2. HDFS storage measurement
# -------------------------------------------

def storage_metrics(path):

    jvm = sc._jvm

    hadoop_path = jvm.org.apache.hadoop.fs.Path(
        path
    )

    filesystem = hadoop_path.getFileSystem(
        sc._jsc.hadoopConfiguration()
    )

    files = filesystem.listFiles(
        hadoop_path,
        True
    )

    total_bytes = 0
    data_files = 0

    while files.hasNext():

        status = files.next()

        name = status.getPath().getName()

        if not name.endswith(".parquet"):
            continue

        total_bytes += status.getLen()

        data_files += 1

    return {
        "data_files": data_files,
        "logical_bytes": total_bytes,
        "size_mib": round(
            total_bytes / (1024 ** 2), 4
        )
    }


def path_exists(path):

    jvm = sc._jvm

    hadoop_path = jvm.org.apache.hadoop.fs.Path(
        path
    )

    filesystem = hadoop_path.getFileSystem(
        sc._jsc.hadoopConfiguration()
    )

    return filesystem.exists(hadoop_path)


# -------------------------------------------
# 3. Validate logical dataset equality
# -------------------------------------------

def validate_dataset(name, source, candidate):

    candidate = candidate.select(
        *source.columns
    )

    expected_types = {
        field.name: field.dataType.simpleString()
        for field in source.schema.fields
    }

    actual_types = {
        field.name: field.dataType.simpleString()
        for field in candidate.schema.fields
    }

    types_match = (
        expected_types == actual_types
    )

    assert types_match, (
        f"Schema mismatch: {name}"
    )

    count = candidate.count()

    assert count == EXPECTED_RECORDS

    missing = source.exceptAll(
        candidate
    ).count()

    extra = candidate.exceptAll(
        source
    ).count()

    result = {
        "dataset": name,
        "record_count": count,
        "column_count": len(candidate.columns),
        "data_types_match": types_match,
        "missing_rows": missing,
        "extra_rows": extra,
        "data_equal": (
            missing == 0
            and extra == 0
        )
    }

    print(
        json.dumps(
            result,
            indent=2
        )
    )

    assert result["data_equal"]

    return result


try:

    executors_before = wait_for_executors()

    # ---------------------------------------
    # 4. Protect existing datasets
    # ---------------------------------------

    assert not path_exists(UNPARTITIONED), (
        "Unpartitioned output already exists"
    )

    assert not path_exists(PARTITIONED), (
        "Partitioned output already exists"
    )

    # ---------------------------------------
    # 5. Read and validate source data
    # ---------------------------------------

    source = spark.read.parquet(SOURCE)

    print("\nSOURCE SCHEMA")

    source.printSchema()

    source_count = source.count()

    print("Source records:", source_count)

    assert source_count == EXPECTED_RECORDS

    assert len(source.columns) == 8

    status_rows = (
        source.groupBy("order_status")
        .count()
        .collect()
    )

    status_counts = {
        row["order_status"]: row["count"]
        for row in status_rows
    }

    assert (
        status_counts == EXPECTED_STATUS_COUNTS
    ), status_counts

    print("\nORDER STATUS DISTRIBUTION")

    for status, count in sorted(
        status_counts.items()
    ):

        percentage = (
            count / source_count * 100
        )

        print(
            f"{status:15s} "
            f"{count:10d} "
            f"{percentage:10.4f}%"
        )

    # ---------------------------------------
    # 6. Prepare equivalent storage layouts
    # ---------------------------------------

    prepared = source.repartition(
        OUTPUT_PARTITIONS,
        "order_id"
    )

    print("\nWRITING UNPARTITIONED DATASET")

    start = time.perf_counter()

    (
        prepared.write
        .mode("errorifexists")
        .option("compression", "snappy")
        .parquet(UNPARTITIONED)
    )

    unpartitioned_write_seconds = (
        time.perf_counter() - start
    )

    print(
        "Unpartitioned write time:",
        round(unpartitioned_write_seconds, 4)
    )

    print("\nWRITING PARTITIONED DATASET")

    start = time.perf_counter()

    (
        prepared.write
        .mode("errorifexists")
        .option("compression", "snappy")
        .partitionBy("order_status")
        .parquet(PARTITIONED)
    )

    partitioned_write_seconds = (
        time.perf_counter() - start
    )

    print(
        "Partitioned write time:",
        round(partitioned_write_seconds, 4)
    )

    # ---------------------------------------
    # 7. Validate both datasets
    # ---------------------------------------

    print("\nVALIDATING UNPARTITIONED DATASET")

    unpartitioned_df = spark.read.parquet(
        UNPARTITIONED
    )

    unpartitioned_validation = validate_dataset(
        "unpartitioned",
        source,
        unpartitioned_df
    )

    print("\nVALIDATING PARTITIONED DATASET")

    partitioned_df = spark.read.parquet(
        PARTITIONED
    )

    partitioned_validation = validate_dataset(
        "partitioned",
        source,
        partitioned_df
    )

    # ---------------------------------------
    # 8. Measure storage
    # ---------------------------------------

    unpartitioned_storage = storage_metrics(
        UNPARTITIONED
    )

    partitioned_storage = storage_metrics(
        PARTITIONED
    )

    assert (
        unpartitioned_storage["data_files"]
        == OUTPUT_PARTITIONS
    )

    print("\nUNPARTITIONED STORAGE")

    print(
        json.dumps(
            unpartitioned_storage,
            indent=2
        )
    )

    print("\nPARTITIONED STORAGE")

    print(
        json.dumps(
            partitioned_storage,
            indent=2
        )
    )

    # ---------------------------------------
    # 9. Profile individual partitions
    # ---------------------------------------

    partition_profiles = []

    total_partition_bytes = 0

    total_partition_files = 0

    print("\nPARTITION PROFILES")

    for status, count in sorted(
        status_counts.items()
    ):

        path = (
            f"{PARTITIONED}/"
            f"order_status={status}"
        )

        metrics = storage_metrics(path)

        assert metrics["data_files"] > 0

        total_partition_bytes += (
            metrics["logical_bytes"]
        )

        total_partition_files += (
            metrics["data_files"]
        )

        profile = {
            "order_status": status,
            "record_count": count,
            "record_share_pct": round(
                count / source_count * 100,
                6
            ),
            **metrics,
            "storage_share_pct": round(
                metrics["logical_bytes"]
                / partitioned_storage["logical_bytes"]
                * 100,
                6
            )
        }

        partition_profiles.append(profile)

        print(json.dumps(profile))

    assert (
        total_partition_bytes
        == partitioned_storage["logical_bytes"]
    )

    assert (
        total_partition_files
        == partitioned_storage["data_files"]
    )

    assert len(partition_profiles) == 8

    # ---------------------------------------
    # 10. Calculate storage differences
    # ---------------------------------------

    storage_change_pct = (
        (
            partitioned_storage["logical_bytes"]
            - unpartitioned_storage["logical_bytes"]
        )
        / unpartitioned_storage["logical_bytes"]
        * 100
    )

    executors_after = executor_count()

    assert executors_after == EXPECTED_EXECUTORS

    # ---------------------------------------
    # 11. Generate structured metrics
    # ---------------------------------------

    result = {
        "application_id": sc.applicationId,
        "source_records": source_count,
        "columns": len(source.columns),
        "initial_output_partitions": OUTPUT_PARTITIONS,
        "executors_before": executors_before,
        "executors_after": executors_after,
        "compression": "snappy",
        "partition_column": "order_status",
        "partition_directories": len(
            partition_profiles
        ),
        "unpartitioned_write_seconds": round(
            unpartitioned_write_seconds,
            4
        ),
        "partitioned_write_seconds": round(
            partitioned_write_seconds,
            4
        ),
        "unpartitioned_storage": (
            unpartitioned_storage
        ),
        "partitioned_storage": (
            partitioned_storage
        ),
        "partitioned_storage_change_pct": round(
            storage_change_pct,
            4
        ),
        "unpartitioned_validation": (
            unpartitioned_validation
        ),
        "partitioned_validation": (
            partitioned_validation
        ),
        "partition_profiles": partition_profiles
    }

    print(
        "\nPARTITION_PREPARATION_JSON:",
        json.dumps(result)
    )

    print("\n" + "=" * 70)

    print(
        "ALL PARTITION PREPARATION CHECKS PASSED"
    )

    print("=" * 70)

finally:

    spark.stop()
