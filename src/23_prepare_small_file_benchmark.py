import json
import math
import statistics
import time

from pyspark.sql import SparkSession


SOURCE = (
    "hdfs://namenode:8020"
    "/datalake/bench/orders_scaled"
)

BASE = (
    "hdfs://namenode:8020"
    "/datalake/bench/small_file_comparison"
)

EXPECTED_RECORDS = 1988820
EXPECTED_EXECUTORS = 2

FILE_COUNTS = [200, 100, 50, 8, 2, 1]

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


spark = (
    SparkSession.builder
    .appName("OlistSmallFileBenchmarkPreparation")
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .config("spark.sql.files.maxRecordsPerFile", "0")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

jvm = sc._jvm
hadoop_conf = sc._jsc.hadoopConfiguration()

Path = jvm.org.apache.hadoop.fs.Path

fs = Path(BASE).getFileSystem(hadoop_conf)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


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


def parquet_file_sizes(path):

    iterator = fs.listFiles(Path(path), True)

    sizes = []

    while iterator.hasNext():

        status = iterator.next()

        if status.getPath().getName().endswith(".parquet"):
            sizes.append(int(status.getLen()))

    return sorted(sizes)


def profile_files(sizes):

    require(
        len(sizes) > 0,
        "No Parquet files found"
    )

    total = sum(sizes)
    mean = statistics.mean(sizes)

    stddev = (
        statistics.pstdev(sizes)
        if len(sizes) > 1
        else 0.0
    )

    return {
        "actual_files": len(sizes),
        "total_bytes": total,
        "total_mib": round(total / 1024**2, 6),
        "minimum_file_bytes": min(sizes),
        "maximum_file_bytes": max(sizes),
        "mean_file_bytes": round(mean, 4),
        "median_file_bytes": statistics.median(sizes),
        "stddev_file_bytes": round(stddev, 4),
        "file_size_cv_pct": round(
            stddev / mean * 100, 4
        ) if mean else 0,
        "files_below_1_mib": sum(
            size < 1024**2 for size in sizes
        ),
        "files_below_4_mib": sum(
            size < 4 * 1024**2 for size in sizes
        ),
        "file_sizes_bytes": sizes,
    }


def schema_signature(df):

    return [
        (field.name, field.dataType.simpleString())
        for field in df.schema.fields
    ]


try:

    print("=" * 70)
    print("SMALL-FILE BENCHMARK DATASET PREPARATION")
    print("=" * 70)

    print(f"Application ID: {sc.applicationId}")
    print(f"Spark version:  {spark.version}")
    print(f"Source:         {SOURCE}")
    print(f"Destination:    {BASE}")

    require(
        not fs.exists(Path(BASE)),
        f"Destination already exists: {BASE}"
    )

    executors_before = wait_for_executors()

    # ------------------------------------------
    # Validate source dataset
    # ------------------------------------------

    orders = spark.read.parquet(SOURCE)

    require(
        set(orders.columns) == set(COLUMNS),
        "Unexpected source columns"
    )

    orders = orders.select(*COLUMNS)

    source_schema = schema_signature(orders)
    source_count = orders.count()

    require(
        source_count == EXPECTED_RECORDS,
        f"Unexpected source count: {source_count}"
    )

    source_sizes = parquet_file_sizes(SOURCE)
    source_profile = profile_files(source_sizes)

    print("\nSOURCE DATASET")

    print(f"Records: {source_count}")
    print(f"Columns: {len(orders.columns)}")
    print(f"Files:   {source_profile['actual_files']}")
    print(f"Size:    {source_profile['total_mib']} MiB")

    orders.printSchema()

    results = []

    # ------------------------------------------
    # Generate all six layouts
    # ------------------------------------------

    for target_files in FILE_COUNTS:

        layout = f"files_{target_files}"
        destination = f"{BASE}/{layout}"

        print("\n" + "=" * 70)
        print(f"PREPARING LAYOUT: {layout}")
        print("=" * 70)

        require(
            executor_count() == EXPECTED_EXECUTORS,
            "Unexpected executor count before write"
        )

        require(
            not fs.exists(Path(destination)),
            f"Layout already exists: {destination}"
        )

        start = time.perf_counter()

        (
            orders
            .repartition(target_files, "order_id")
            .write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(destination)
        )

        write_time = time.perf_counter() - start

        require(
            math.isfinite(write_time) and write_time > 0,
            "Invalid write execution time"
        )

        print(f"Write completed in {write_time:.4f}s")

        # --------------------------------------
        # Validate generated data
        # --------------------------------------

        generated = (
            spark.read.parquet(destination)
            .select(*COLUMNS)
        )

        generated_count = generated.count()

        require(
            generated_count == EXPECTED_RECORDS,
            f"Record count mismatch: {layout}"
        )

        schema_matches = (
            schema_signature(generated) == source_schema
        )

        require(
            schema_matches,
            f"Schema mismatch: {layout}"
        )

        print("Validating missing source records...")

        missing_records = (
            orders.exceptAll(generated).count()
        )

        print("Validating unexpected generated records...")

        extra_records = (
            generated.exceptAll(orders).count()
        )

        require(
            missing_records == 0,
            f"Missing records: {layout}"
        )

        require(
            extra_records == 0,
            f"Unexpected records: {layout}"
        )

        # --------------------------------------
        # Profile actual files
        # --------------------------------------

        sizes = parquet_file_sizes(destination)
        profile = profile_files(sizes)

        require(
            profile["actual_files"] == target_files,
            f"File count mismatch: {layout}"
        )

        require(
            min(sizes) > 0,
            f"Empty physical file: {layout}"
        )

        executors_after = executor_count()

        require(
            executors_after == EXPECTED_EXECUTORS,
            "Unexpected executor count after validation"
        )

        result = {
            "layout": layout,
            "path": destination,
            "target_files": target_files,
            "records": generated_count,
            "columns": len(COLUMNS),
            "schema_matches": schema_matches,
            "missing_records": missing_records,
            "extra_records": extra_records,
            "data_equal": True,
            "compression": "snappy",
            "distribution_key": "order_id",
            "write_time_seconds": round(write_time, 4),
            "executors_after": executors_after,
            **profile,
        }

        results.append(result)

        print("\nLAYOUT VALIDATION")

        print(f"Layout:          {layout}")
        print(f"Records:         {generated_count}")
        print(f"Target files:    {target_files}")
        print(f"Actual files:    {profile['actual_files']}")
        print(f"Storage MiB:     {profile['total_mib']}")
        print(f"Missing records: {missing_records}")
        print(f"Extra records:   {extra_records}")
        print(f"Schema matches:  {schema_matches}")

        print(
            "SMALL_FILE_LAYOUT_JSON: "
            + json.dumps(result, sort_keys=True)
        )

        print(f"LAYOUT VALIDATION PASSED: {layout}")

    # ------------------------------------------
    # Compare storage configurations
    # ------------------------------------------

    baseline = next(
        row for row in results
        if row["target_files"] == 200
    )

    for row in results:

        row["storage_reduction_vs_200_pct"] = round(
            (
                baseline["total_bytes"]
                - row["total_bytes"]
            )
            / baseline["total_bytes"] * 100,
            4
        )

        row["file_count_reduction_vs_200_pct"] = round(
            (200 - row["actual_files"]) / 200 * 100,
            4
        )

    require(
        len(results) == 6,
        "Expected six validated layouts"
    )

    executors_after = executor_count()

    require(
        executors_after == EXPECTED_EXECUTORS,
        "Unexpected final executor count"
    )

    report = {
        "application_id": sc.applicationId,
        "spark_version": spark.version,
        "source": SOURCE,
        "source_records": source_count,
        "source_schema": source_schema,
        "source_profile": source_profile,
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
        "compression": "snappy",
        "validated_layouts": len(results),
        "layouts": results,
    }

    print("\n" + "=" * 90)
    print("FINAL STORAGE COMPARISON")
    print("=" * 90)

    print(
        f"{'Layout':15s}"
        f"{'Files':>8s}"
        f"{'Size MiB':>15s}"
        f"{'Write sec':>15s}"
        f"{'Reduction %':>15s}"
    )

    for row in results:

        print(
            f"{row['layout']:15s}"
            f"{row['actual_files']:8d}"
            f"{row['total_mib']:15.4f}"
            f"{row['write_time_seconds']:15.4f}"
            f"{row['storage_reduction_vs_200_pct']:15.4f}"
        )

    print(
        "\nSMALL_FILE_PREPARATION_JSON: "
        + json.dumps(report, sort_keys=True)
    )

    print("\n" + "=" * 70)
    print("ALL SMALL-FILE PREPARATION CHECKS PASSED")
    print("=" * 70)

    print(f"Validated layouts: {len(results)}")
    print(f"Records per layout: {source_count}")
    print(f"Total Parquet files: {sum(FILE_COUNTS)}")

finally:
    spark.stop()
