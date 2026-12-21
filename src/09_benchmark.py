import sys
import time
import json
import hashlib

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    broadcast,
    count,
    sum as spark_sum
)


# 1. Benchmark configuration

shuffle_partitions = (
    int(sys.argv[1]) if len(sys.argv) > 1 else 200
)

use_broadcast = (
    sys.argv[2].lower() == "true"
    if len(sys.argv) > 2 else False
)

use_aqe = (
    sys.argv[3].lower() == "true"
    if len(sys.argv) > 3 else False
)

trial = int(sys.argv[4]) if len(sys.argv) > 4 else 1


# 2. Initialize Spark

spark = (
    SparkSession.builder
    .appName("OlistSparkBenchmark")
    .config(
        "spark.sql.shuffle.partitions",
        shuffle_partitions
    )
    .config(
        "spark.sql.adaptive.enabled",
        str(use_aqe).lower()
    )
    .config(
        "spark.sql.autoBroadcastJoinThreshold",
        "-1"
    )
    .config(
        "spark.sql.adaptive.autoBroadcastJoinThreshold",
        "-1"
    )
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")


# 3. Verify executor availability

expected_executors = 2

for attempt in range(30):

    registered_executors = (
        sc._jsc.sc()
        .getExecutorMemoryStatus()
        .size() - 1
    )

    if registered_executors >= expected_executors:
        break

    time.sleep(3)

if registered_executors != expected_executors:

    spark.stop()

    raise RuntimeError(
        f"Expected {expected_executors} executors, "
        f"but found {registered_executors}"
    )


# 4. Read benchmark datasets

BASE = "hdfs://namenode:8020/datalake/bench"

CLEANED = "hdfs://namenode:8020/datalake/cleaned"

items = spark.read.parquet(
    f"{BASE}/order_items_scaled"
)

orders = spark.read.parquet(
    f"{BASE}/orders_scaled"
)

customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
)

products = spark.read.parquet(
    f"{CLEANED}/olist_products_dataset"
)

sellers = spark.read.parquet(
    f"{CLEANED}/olist_sellers_dataset"
)


# 5. Construct joins

joined = (
    items
    .join(orders, "order_id")
    .join(customers, "customer_id")
)

if use_broadcast:

    joined = (
        joined
        .join(broadcast(products), "product_id")
        .join(broadcast(sellers), "seller_id")
    )

else:

    joined = (
        joined
        .join(products, "product_id")
        .join(sellers, "seller_id")
    )


# 6. Construct aggregation

result = (
    joined
    .groupBy(
        "customer_state",
        "product_category_name"
    )
    .agg(
        count("*").alias("item_count"),
        spark_sum("price").alias("total_sales")
    )
)


# 7. Print configuration

print("\n===== BENCHMARK CONFIGURATION =====")

print("Trial:", trial)
print("Shuffle partitions:", shuffle_partitions)
print("Broadcast enabled:", use_broadcast)
print("AQE enabled:", use_aqe)
print("Registered executors:", registered_executors)


# 8. Measure actual execution

start = time.perf_counter()

rows = result.collect()

elapsed = time.perf_counter() - start


# 9. Verify result consistency

canonical_rows = []

for row in rows:

    canonical_rows.append({

        "customer_state":
            row["customer_state"],

        "product_category_name":
            row["product_category_name"],

        "item_count":
            row["item_count"],

        "total_sales":
            round(float(row["total_sales"]), 2)
            if row["total_sales"] is not None
            else None

    })

canonical_rows.sort(
    key=lambda row: (
        str(row["customer_state"]),
        str(row["product_category_name"])
    )
)

canonical_json = json.dumps(
    canonical_rows,
    sort_keys=True
)

checksum = hashlib.sha256(
    canonical_json.encode("utf-8")
).hexdigest()


# 10. Generate benchmark metrics

metrics = {

    "application_id": sc.applicationId,

    "trial": trial,

    "shuffle_partitions": shuffle_partitions,

    "broadcast": use_broadcast,

    "aqe": use_aqe,

    "executors": registered_executors,

    "executor_memory":
        sc.getConf().get("spark.executor.memory"),

    "executor_cores":
        sc.getConf().get("spark.executor.cores"),

    "result_rows": len(rows),

    "total_items": sum(
        row["item_count"] for row in rows
    ),

    "execution_time_seconds": round(elapsed, 4),

    "result_checksum": checksum

}


# 11. Print benchmark results

print("\n===== BENCHMARK RESULTS =====")

for key, value in metrics.items():
    print(f"{key}: {value}")

print(
    "BENCHMARK_JSON:",
    json.dumps(metrics)
)


# 12. Print physical execution plan

print("\n===== PHYSICAL EXECUTION PLAN =====")

result.explain(mode="formatted")


# 13. Stop Spark

spark.stop()
