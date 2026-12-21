import json
import statistics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("OlistAdaptiveSalting")
    .config("spark.sql.shuffle.partitions", "50")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


BASE = "hdfs://namenode:8020/datalake/bench"

PARTITIONS = 50
EXPECTED_RECORDS = 1988820


customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
).select(
    "customer_id",
    "customer_state"
)


# ==========================================
# Calculate key frequencies
# ==========================================

frequencies = (
    customers.groupBy("customer_state")
    .count()
    .cache()
)

print("\nCUSTOMER STATE FREQUENCIES")

frequencies.orderBy(
    F.desc("count")
).show(30, truncate=False)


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
        (pid, count_map.get(pid, 0))
        for pid in range(PARTITIONS)
    ]

    sizes = [
        count for _, count in counts
    ]

    total = sum(sizes)

    if total != EXPECTED_RECORDS:
        raise RuntimeError(
            f"{name}: Record count mismatch"
        )

    average = statistics.mean(sizes)

    metrics = {
        "configuration": name,
        "partitions": len(sizes),
        "total_records": total,
        "empty_partitions": sizes.count(0),
        "non_empty_partitions": sum(
            size > 0 for size in sizes
        ),
        "min_partition_size": min(sizes),
        "max_partition_size": max(sizes),
        "mean_partition_size": round(average, 2),
        "median_partition_size": statistics.median(sizes),
        "stddev_partition_size": round(
            statistics.pstdev(sizes), 2
        ),
        "max_to_average_ratio": round(
            max(sizes) / average, 4
        ),
        "largest_partition_share_pct": round(
            max(sizes) / total * 100, 4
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

    for pid, count in largest:
        print(
            f"Partition {pid}: {count:,} records"
        )

    print(
        "ADAPTIVE_JSON:",
        json.dumps(metrics)
    )

    print(
        "ADAPTIVE_COUNTS_JSON:",
        json.dumps({
            "configuration": name,
            "counts": counts
        })
    )

    return metrics


results = []


# ==========================================
# Experiment A: Baseline
# ==========================================

baseline = customers.repartition(
    PARTITIONS,
    "customer_state"
)

results.append(
    profile_partitions(
        baseline,
        "baseline"
    )
)


# ==========================================
# Experiment B: SP-only salting
# ==========================================

sp_salted = customers.withColumn(
    "salt",
    F.when(
        F.col("customer_state") == "SP",
        F.pmod(
            F.xxhash64("customer_id"),
            F.lit(16)
        )
    ).otherwise(F.lit(0))
)

sp_partitioned = sp_salted.repartition(
    PARTITIONS,
    "customer_state",
    "salt"
)

results.append(
    profile_partitions(
        sp_partitioned,
        "sp_only_16"
    )
)


# ==========================================
# Frequency-based salting function
# ==========================================

def adaptive_salting(target_size):

    salt_config = frequencies.withColumn(
        "salt_buckets",
        F.greatest(
            F.lit(1),
            F.ceil(
                F.col("count") / F.lit(target_size)
            ).cast("int")
        )
    )

    print("\n" + "=" * 60)
    print("TARGET KEY SIZE:", target_size)
    print("=" * 60)

    salt_config.orderBy(
        F.desc("count")
    ).show(30, truncate=False)

    config = salt_config.select(
        "customer_state",
        "salt_buckets"
    )

    c = customers.alias("c")
    s = F.broadcast(config).alias("s")

    joined = c.join(
        s,
        F.col("c.customer_state").eqNullSafe(
            F.col("s.customer_state")
        ),
        "left"
    ).select(
        F.col("c.customer_id").alias("customer_id"),
        F.col("c.customer_state").alias("customer_state"),
        F.coalesce(
            F.col("s.salt_buckets"),
            F.lit(1)
        ).alias("salt_buckets")
    )

    salted = joined.withColumn(
        "salt",
        F.pmod(
            F.xxhash64("customer_id"),
            F.col("salt_buckets")
        )
    )

    partitioned = salted.repartition(
        PARTITIONS,
        "customer_state",
        "salt"
    )

    return profile_partitions(
        partitioned,
        f"adaptive_{target_size}"
    )


# ==========================================
# Experiments C, D and E
# ==========================================

for target_size in [40000, 20000, 10000]:

    results.append(
        adaptive_salting(target_size)
    )


# ==========================================
# Final comparison
# ==========================================

baseline_max = results[0]["max_partition_size"]

print("\n" + "=" * 90)
print("ADAPTIVE SALTING COMPARISON")
print("=" * 90)

print(
    f"{'Configuration':<22}"
    f"{'Max partition':>16}"
    f"{'Skew ratio':>14}"
    f"{'Empty':>10}"
    f"{'Reduction':>14}"
)

for row in results:

    maximum = row["max_partition_size"]

    reduction = (
        (baseline_max - maximum)
        / baseline_max
    ) * 100

    print(
        f"{row['configuration']:<22}"
        f"{maximum:>16,}"
        f"{row['max_to_average_ratio']:>14.2f}"
        f"{row['empty_partitions']:>10}"
        f"{reduction:>13.2f}%"
    )


best = min(
    results,
    key=lambda row: row["max_partition_size"]
)

print("\nBEST CONFIGURATION:", best["configuration"])

print(
    "Largest partition:",
    best["max_partition_size"]
)

print(
    "Skew ratio:",
    best["max_to_average_ratio"]
)

print(
    "Records preserved:",
    best["total_records"]
)

frequencies.unpersist()

print("\nADAPTIVE SALTING ANALYSIS COMPLETED")

spark.stop()
