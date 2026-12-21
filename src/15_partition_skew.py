import json
import statistics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("OlistPartitionSkewAnalysis")
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


BASE = "hdfs://namenode:8020/datalake/bench"

PARTITIONS = 50
SALT_BUCKETS = 16
EXPECTED_RECORDS = 1988820


customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
).select(
    "customer_id",
    "customer_state"
)


# ==========================================
# Partition profiling function
# ==========================================

def profile_partitions(df, name):

    partition_counts = (
        df.withColumn(
            "partition_id",
            F.spark_partition_id()
        )
        .groupBy("partition_id")
        .count()
        .collect()
    )

    count_map = {
        row["partition_id"]: row["count"]
        for row in partition_counts
    }

    if any(
        pid < 0 or pid >= PARTITIONS
        for pid in count_map
    ):
        raise RuntimeError("Unexpected partition ID")

    counts = [
        (partition_id, count_map.get(partition_id, 0))
        for partition_id in range(PARTITIONS)
    ]

    sizes = [
        count for _, count in counts
    ]

    total = sum(sizes)
    average = statistics.mean(sizes)
    maximum = max(sizes)
    minimum = min(sizes)

    metrics = {
        "configuration": name,
        "partitions": len(sizes),
        "total_records": total,
        "empty_partitions": sizes.count(0),
        "non_empty_partitions": sum(
            size > 0 for size in sizes
        ),
        "min_partition_size": minimum,
        "max_partition_size": maximum,
        "mean_partition_size": round(average, 2),
        "median_partition_size": statistics.median(sizes),
        "stddev_partition_size": round(
            statistics.pstdev(sizes), 2
        ),
        "max_to_average_ratio": round(
            maximum / average, 4
        ),
        "largest_partition_share_pct": round(
            maximum / total * 100, 4
        )
    }

    print("\n" + "=" * 60)
    print("PARTITION PROFILE:", name)
    print("=" * 60)

    for key, value in metrics.items():
        print(f"{key}: {value}")

    print("\nTop 10 largest partitions:")

    largest = sorted(
        counts,
        key=lambda row: row[1],
        reverse=True
    )[:10]

    for partition_id, count in largest:
        print(
            f"Partition {partition_id}: "
            f"{count:,} records"
        )

    print(
        "PARTITION_JSON:",
        json.dumps(metrics)
    )

    print(
        "PARTITION_COUNTS_JSON:",
        json.dumps({
            "configuration": name,
            "counts": counts
        })
    )

    return metrics


# ==========================================
# Experiment A: Without salting
# ==========================================

baseline = customers.repartition(
    PARTITIONS,
    "customer_state"
)

baseline_metrics = profile_partitions(
    baseline,
    "baseline"
)


# ==========================================
# Experiment B: With salting
# ==========================================

salted = customers.withColumn(
    "salt",
    F.when(
        F.col("customer_state") == "SP",
        F.pmod(
            F.xxhash64("customer_id"),
            F.lit(SALT_BUCKETS)
        )
    ).otherwise(F.lit(0))
)

salted_partitioned = salted.repartition(
    PARTITIONS,
    "customer_state",
    "salt"
)

salted_metrics = profile_partitions(
    salted_partitioned,
    "salted"
)


# ==========================================
# Verify record preservation
# ==========================================

if baseline_metrics["total_records"] != EXPECTED_RECORDS:
    raise RuntimeError(
        "Baseline record count mismatch"
    )

if salted_metrics["total_records"] != EXPECTED_RECORDS:
    raise RuntimeError(
        "Salted record count mismatch"
    )


# ==========================================
# Compare partition imbalance
# ==========================================

before = baseline_metrics["max_partition_size"]
after = salted_metrics["max_partition_size"]

reduction = (
    (before - after) / before
) * 100

print("\n" + "=" * 60)
print("SKEW OPTIMIZATION COMPARISON")
print("=" * 60)

print("Records preserved:", EXPECTED_RECORDS)
print("Salt buckets:", SALT_BUCKETS)
print("Largest partition before:", before)
print("Largest partition after:", after)

print(
    "Largest partition reduction (%):",
    round(reduction, 2)
)

print(
    "Baseline skew ratio:",
    baseline_metrics["max_to_average_ratio"]
)

print(
    "Salted skew ratio:",
    salted_metrics["max_to_average_ratio"]
)

print("\nPARTITION SKEW ANALYSIS COMPLETED")

spark.stop()
