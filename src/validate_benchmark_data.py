from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("OlistBenchmarkDataValidation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://namenode:8020/datalake/bench"
CLEANED = "hdfs://namenode:8020/datalake/cleaned"

REPLICATION_FACTOR = 20

datasets = [
    ("Order Items", "olist_order_items_dataset",
     "order_items_scaled"),

    ("Orders", "olist_orders_dataset",
     "orders_scaled"),

    ("Customers", "olist_customers_dataset",
     "customers_scaled")
]

print("\n===== DATASET VALIDATION =====")

all_passed = True

for name, original_path, scaled_path in datasets:

    original = spark.read.parquet(
        f"{CLEANED}/{original_path}"
    )

    scaled = spark.read.parquet(
        f"{BASE}/{scaled_path}"
    )

    original_count = original.count()
    scaled_count = scaled.count()

    expected_count = (
        original_count * REPLICATION_FACTOR
    )

    passed = scaled_count == expected_count

    print(f"\nDataset: {name}")
    print(f"Original rows: {original_count}")
    print(f"Expected scaled rows: {expected_count}")
    print(f"Actual scaled rows: {scaled_count}")
    print(f"Status: {'PASS' if passed else 'FAIL'}")

    all_passed = all_passed and passed


items = spark.read.parquet(
    f"{BASE}/order_items_scaled"
)

orders = spark.read.parquet(
    f"{BASE}/orders_scaled"
)

customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
)


print("\n===== PRIMARY KEY VALIDATION =====")

for name, df, key in [
    ("Orders", orders, "order_id"),
    ("Customers", customers, "customer_id")
]:

    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    null_keys = df.filter(
        col(key).isNull()
    ).count()

    passed = duplicate_keys == 0 and null_keys == 0

    print(f"\nDataset: {name}")
    print(f"Duplicate keys: {duplicate_keys}")
    print(f"Null keys: {null_keys}")
    print(f"Status: {'PASS' if passed else 'FAIL'}")

    all_passed = all_passed and passed


print("\n===== REFERENTIAL INTEGRITY =====")

orphan_items = (
    items.join(
        orders.select("order_id"),
        "order_id",
        "left_anti"
    )
    .count()
)

orphan_orders = (
    orders.join(
        customers.select("customer_id"),
        "customer_id",
        "left_anti"
    )
    .count()
)

print("Order items without matching orders:",
      orphan_items)

print("Orders without matching customers:",
      orphan_orders)

all_passed = (
    all_passed
    and orphan_items == 0
    and orphan_orders == 0
)

print("\n===== FINAL VALIDATION =====")

if all_passed:
    print("SUCCESS: All validation checks passed.")
else:
    print("WARNING: Some validation checks failed.")

spark.stop()
