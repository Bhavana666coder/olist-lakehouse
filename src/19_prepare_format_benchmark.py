import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SOURCE = (
    "hdfs://namenode:8020"
    "/datalake/bench/orders_scaled"
)

OUTPUT = (
    "hdfs://namenode:8020"
    "/datalake/bench/format_comparison"
)

CSV_PATH = f"{OUTPUT}/orders_csv"
PARQUET_PATH = f"{OUTPUT}/orders_parquet"

EXPECTED_RECORDS = 1988820
OUTPUT_PARTITIONS = 8
EXPECTED_EXECUTORS = 2

CSV_OPTIONS = {
    "header": "true",
    "nullValue": "__OLIST_NULL__",
    "emptyValue": "",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss.SSSSSS",
    "dateFormat": "yyyy-MM-dd",
    "encoding": "UTF-8"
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


def storage_statistics(spark, path):

    jvm = spark.sparkContext._jvm

    conf = spark.sparkContext._jsc.hadoopConfiguration()

    hdfs_path = jvm.org.apache.hadoop.fs.Path(path)

    fs = hdfs_path.getFileSystem(conf)

    files = fs.listFiles(hdfs_path, True)

    total_bytes = 0
    data_files = 0

    while files.hasNext():

        status = files.next()
        name = status.getPath().getName()

        if name.startswith("_") or name.startswith("."):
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


def validate_data(reference, candidate, name):

    print(f"\nVALIDATING {name.upper()}")

    require(
        reference.columns == candidate.columns,
        f"{name}: column mismatch"
    )

    reference_types = [
        (field.name, field.dataType.simpleString())
        for field in reference.schema.fields
    ]

    candidate_types = [
        (field.name, field.dataType.simpleString())
        for field in candidate.schema.fields
    ]

    require(
        reference_types == candidate_types,
        f"{name}: data type mismatch"
    )

    count = candidate.count()

    require(
        count == EXPECTED_RECORDS,
        f"{name}: unexpected record count"
    )

    missing_rows = (
        reference.exceptAll(candidate).count()
    )

    extra_rows = (
        candidate.exceptAll(reference).count()
    )

    require(
        missing_rows == 0,
        f"{name}: missing or changed rows"
    )

    require(
        extra_rows == 0,
        f"{name}: extra or changed rows"
    )

    result = {
        "format": name,
        "record_count": count,
        "column_count": len(candidate.columns),
        "data_types_match": True,
        "missing_rows": missing_rows,
        "extra_rows": extra_rows,
        "data_equal": True
    }

    print(json.dumps(result, indent=2))

    return result


def main():

    spark = (
        SparkSession.builder
        .appName("OlistFormatBenchmarkPreparation")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.csv.parser.columnPruning.enabled",
            "true"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 70)
        print("OLIST CSV VS PARQUET DATA PREPARATION")
        print("=" * 70)

        wait_for_executors(spark)

        source = spark.read.parquet(SOURCE)

        print("\nORIGINAL SCHEMA")
        source.printSchema()

        print(
            "SCHEMA_JSON:",
            source.schema.json()
        )

        source_count = source.count()

        print(
            f"\nOriginal records: {source_count:,}"
        )

        require(
            source_count == EXPECTED_RECORDS,
            "Unexpected source record count"
        )

        # Ensure the CSV null marker does not
        # already exist in any string column.

        string_columns = [
            field.name
            for field in source.schema.fields
            if field.dataType.simpleString() == "string"
        ]

        for name in string_columns:

            collision = (
                source
                .filter(
                    F.col(name) == CSV_OPTIONS["nullValue"]
                )
                .limit(1)
                .count()
            )

            require(
                collision == 0,
                f"CSV null marker collision: {name}"
            )

        prepared = source.repartition(
            OUTPUT_PARTITIONS,
            "order_id"
        )

        print("\nWRITING CSV DATASET")

        start = time.perf_counter()

        (
            prepared.write
            .mode("errorifexists")
            .options(**CSV_OPTIONS)
            .option("compression", "none")
            .csv(CSV_PATH)
        )

        csv_write_time = time.perf_counter() - start

        print(
            f"CSV write time: {csv_write_time:.4f}s"
        )

        print("\nWRITING PARQUET DATASET")

        start = time.perf_counter()

        (
            prepared.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(PARQUET_PATH)
        )

        parquet_write_time = (
            time.perf_counter() - start
        )

        print(
            f"Parquet write time: "
            f"{parquet_write_time:.4f}s"
        )

        csv_df = (
            spark.read
            .schema(source.schema)
            .options(**CSV_OPTIONS)
            .option("mode", "FAILFAST")
            .csv(CSV_PATH)
        )

        parquet_df = spark.read.parquet(
            PARQUET_PATH
        )

        csv_validation = validate_data(
            source,
            csv_df,
            "csv"
        )

        parquet_validation = validate_data(
            source,
            parquet_df,
            "parquet"
        )

        csv_storage = storage_statistics(
            spark,
            CSV_PATH
        )

        parquet_storage = storage_statistics(
            spark,
            PARQUET_PATH
        )

        require(
            csv_storage["data_files"]
            == OUTPUT_PARTITIONS,
            "Unexpected CSV file count"
        )

        require(
            parquet_storage["data_files"]
            == OUTPUT_PARTITIONS,
            "Unexpected Parquet file count"
        )

        require(
            csv_storage["logical_bytes"] > 0
            and parquet_storage["logical_bytes"] > 0,
            "Invalid storage size"
        )

        storage_reduction = (
            (
                csv_storage["logical_bytes"]
                - parquet_storage["logical_bytes"]
            )
            / csv_storage["logical_bytes"]
            * 100
        )

        storage_ratio = (
            csv_storage["logical_bytes"]
            / parquet_storage["logical_bytes"]
        )

        actual_executors = executor_count(spark)

        require(
            actual_executors == EXPECTED_EXECUTORS,
            "Unexpected final executor count"
        )

        result = {
            "application_id": (
                spark.sparkContext.applicationId
            ),
            "source_records": source_count,
            "columns": len(source.columns),
            "output_partitions": OUTPUT_PARTITIONS,
            "executors": actual_executors,
            "csv_compression": "none",
            "parquet_compression": "snappy",
            "csv_write_seconds": round(
                csv_write_time, 4
            ),
            "parquet_write_seconds": round(
                parquet_write_time, 4
            ),
            "csv_storage": csv_storage,
            "parquet_storage": parquet_storage,
            "storage_reduction_pct": round(
                storage_reduction, 4
            ),
            "csv_to_parquet_size_ratio": round(
                storage_ratio, 4
            ),
            "csv_validation": csv_validation,
            "parquet_validation": parquet_validation
        }

        print("\n" + "=" * 70)
        print("FORMAT COMPARISON RESULTS")
        print("=" * 70)

        print(json.dumps(result, indent=2))

        print(
            "FORMAT_PREPARATION_JSON:",
            json.dumps(result)
        )

        print(
            "\nALL FORMAT PREPARATION CHECKS PASSED"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
