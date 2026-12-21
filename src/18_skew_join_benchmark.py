import sys
import time
import json
import hashlib

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ==========================================
# Benchmark configuration
# ==========================================

MODE = sys.argv[1] if len(sys.argv) > 1 else "baseline"
TRIAL = int(sys.argv[2]) if len(sys.argv) > 2 else 1

VALID_MODES = [
    "baseline",
    "aqe",
    "salted",
    "broadcast"
]

if MODE not in VALID_MODES:
    raise ValueError(f"Invalid benchmark mode: {MODE}")

PARTITIONS = 50
TARGET_SIZE = 10000
EXPECTED_RECORDS = 1988820
EXPECTED_STATES = 27
EXPECTED_EXECUTORS = 2

USE_AQE = MODE == "aqe"


# ==========================================
# Spark session
# ==========================================

spark = (
    SparkSession.builder
    .appName(f"OlistSkewJoin_{MODE}_{TRIAL}")
    .config(
        "spark.sql.shuffle.partitions",
        str(PARTITIONS)
    )
    .config(
        "spark.sql.adaptive.enabled",
        str(USE_AQE).lower()
    )
    .config(
        "spark.sql.autoBroadcastJoinThreshold",
        "-1"
    )
    .config(
        "spark.sql.adaptive.autoBroadcastJoinThreshold",
        "-1"
    )
    .config(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "false"
    )
    .config(
        "spark.sql.adaptive.skewJoin.enabled",
        "true"
    )
    .config(
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
        "3"
    )
    .config(
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
        "1048576"
    )
    .config(
        "spark.sql.adaptive.advisoryPartitionSizeInBytes",
        "4194304"
    )
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")


# ==========================================
# Verify executor resources
# ==========================================

def executor_count():

    return (
        sc._jsc.sc()
        .getExecutorMemoryStatus()
        .size() - 1
    )


for attempt in range(30):

    registered = executor_count()

    if registered >= EXPECTED_EXECUTORS:
        break

    time.sleep(3)


if registered != EXPECTED_EXECUTORS:

    spark.stop()

    raise RuntimeError(
        f"Expected {EXPECTED_EXECUTORS} executors, "
        f"found {registered}"
    )


# ==========================================
# Read customer dataset
# ==========================================

BASE = "hdfs://namenode:8020/datalake/bench"

customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
).select(
    "customer_id",
    "customer_state"
)


# ==========================================
# Prepare common dimension
# ==========================================

state_dimension = (
    customers.groupBy("customer_state")
    .agg(
        F.count("*").alias("state_customer_count")
    )
    .withColumn(
        "salt_buckets",
        F.greatest(
            F.lit(1),
            F.ceil(
                F.col("state_customer_count")
                / F.lit(TARGET_SIZE)
            ).cast("int")
        )
    )
    .cache()
)

dimension_count = state_dimension.count()

assert dimension_count == EXPECTED_STATES


# ==========================================
# Benchmark configuration
# ==========================================

print("\n" + "=" * 60)
print("SKEW JOIN BENCHMARK CONFIGURATION")
print("=" * 60)

print("Mode:", MODE)
print("Trial:", TRIAL)
print("AQE enabled:", USE_AQE)
print("Shuffle partitions:", PARTITIONS)
print("Registered executors:", registered)
print("Original dimension rows:", dimension_count)
print("Target salted key size:", TARGET_SIZE)


# ==========================================
# Start timed workload
# ==========================================

start = time.perf_counter()


# ==========================================
# Baseline and AQE joins
# ==========================================

if MODE in ["baseline", "aqe"]:

    joined = customers.hint("merge").join(
        state_dimension.select(
            "customer_state",
            "state_customer_count"
        ).hint("merge"),
        "customer_state",
        "inner"
    )


# ==========================================
# Manual salted join
# ==========================================

elif MODE == "salted":

    salt_config = state_dimension.select(
        "customer_state",
        "salt_buckets"
    )

    salted_customers = (
        customers.join(
            F.broadcast(salt_config),
            "customer_state",
            "inner"
        )
        .withColumn(
            "salt",
            F.pmod(
                F.xxhash64("customer_id"),
                F.col("salt_buckets")
            ).cast("long")
        )
    )

    salted_dimension = (
        state_dimension
        .withColumn(
            "salt",
            F.explode(
                F.sequence(
                    F.lit(0),
                    F.col("salt_buckets") - 1
                )
            )
        )
        .withColumn(
            "salt",
            F.col("salt").cast("long")
        )
        .select(
            "customer_state",
            "salt",
            "state_customer_count"
        )
    )

    joined = salted_customers.hint("merge").join(
        salted_dimension.hint("merge"),
        ["customer_state", "salt"],
        "inner"
    )


# ==========================================
# Broadcast join
# ==========================================

else:

    joined = customers.join(
        F.broadcast(
            state_dimension.select(
                "customer_state",
                "state_customer_count"
            )
        ),
        "customer_state",
        "inner"
    )


# ==========================================
# Identical aggregation for every mode
# ==========================================

result = (
    joined.groupBy("customer_state")
    .agg(
        F.count("*").alias("customer_count"),
        F.min("customer_id").alias("min_customer_id"),
        F.max("customer_id").alias("max_customer_id"),
        F.min("state_customer_count").alias(
            "dimension_min_count"
        ),
        F.max("state_customer_count").alias(
            "dimension_max_count"
        ),
        F.sum(
            F.xxhash64("customer_id").cast("decimal(38,0)")
        ).alias("customer_hash_sum")
    )
)

rows = result.collect()

elapsed = time.perf_counter() - start


# ==========================================
# Verify result correctness
# ==========================================

total_records = sum(
    row["customer_count"] for row in rows
)

assert total_records == EXPECTED_RECORDS
assert len(rows) == EXPECTED_STATES

for row in rows:

    assert (
        row["customer_count"]
        == row["dimension_min_count"]
        == row["dimension_max_count"]
    ), f"State count mismatch: {row['customer_state']}"


# ==========================================
# Generate deterministic checksum
# ==========================================

canonical_rows = []

for row in rows:

    canonical_rows.append({
        "customer_state": row["customer_state"],
        "customer_count": row["customer_count"],
        "min_customer_id": row["min_customer_id"],
        "max_customer_id": row["max_customer_id"],
        "dimension_min_count": row["dimension_min_count"],
        "dimension_max_count": row["dimension_max_count"],
        "customer_hash_sum": str(row["customer_hash_sum"])
    })

canonical_rows.sort(
    key=lambda row: row["customer_state"]
)

canonical_json = json.dumps(
    canonical_rows,
    sort_keys=True
)

checksum = hashlib.sha256(
    canonical_json.encode("utf-8")
).hexdigest()


# ==========================================
# Collect execution plan
# ==========================================

physical_plan = (
    result._jdf
    .queryExecution()
    .executedPlan()
    .toString()
)

executors_after = executor_count()

if executors_after != EXPECTED_EXECUTORS:
    raise RuntimeError(
        f"Executor count changed to {executors_after}"
    )


# ==========================================
# Benchmark metrics
# ==========================================

metrics = {
    "application_id": sc.applicationId,
    "mode": MODE,
    "trial": TRIAL,
    "aqe_enabled": USE_AQE,
    "shuffle_partitions": PARTITIONS,
    "executors_before": registered,
    "executors_after": executors_after,
    "executor_memory": sc.getConf().get(
        "spark.executor.memory"
    ),
    "executor_cores": sc.getConf().get(
        "spark.executor.cores"
    ),
    "result_rows": len(rows),
    "total_records": total_records,
    "execution_time_seconds": round(elapsed, 4),
    "result_checksum": checksum,
    "skew_plan_marker_detected": (
        "isSkew=true" in physical_plan
        or "AQEShuffleRead skewed" in physical_plan
    )
}


print("\n" + "=" * 60)
print("SKEW JOIN BENCHMARK RESULTS")
print("=" * 60)

for key, value in metrics.items():

    print(f"{key}: {value}")

print(
    "SKEW_BENCHMARK_JSON:",
    json.dumps(metrics)
)


print("\n" + "=" * 60)
print("PHYSICAL EXECUTION PLAN")
print("=" * 60)

result.explain(mode="formatted")


state_dimension.unpersist()

print("\nSKEW JOIN BENCHMARK COMPLETED")

spark.stop()
