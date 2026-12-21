from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("OlistDataSkewProfiling")
    .config("spark.sql.shuffle.partitions", "50")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://namenode:8020/datalake/bench"
CLEANED = "hdfs://namenode:8020/datalake/cleaned"


items = spark.read.parquet(
    f"{BASE}/order_items_scaled"
)

customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
)

products = spark.read.parquet(
    f"{CLEANED}/olist_products_dataset"
)


def profile_key(df, key):

    print("\n" + "=" * 60)
    print("SKEW PROFILE:", key)
    print("=" * 60)

    frequencies = (
        df.groupBy(key)
        .count()
        .cache()
    )

    stats = frequencies.agg(
        F.count("*").alias("distinct_keys"),
        F.sum("count").alias("total_records"),
        F.min("count").alias("min_frequency"),
        F.max("count").alias("max_frequency"),
        F.avg("count").alias("avg_frequency"),
        F.stddev("count").alias("stddev_frequency")
    ).first()

    distinct_keys = stats["distinct_keys"]
    total = stats["total_records"]
    minimum = stats["min_frequency"]
    maximum = stats["max_frequency"]
    average = stats["avg_frequency"]
    stddev = stats["stddev_frequency"]

    print("Distinct key groups:", distinct_keys)
    print("Total records:", total)
    print("Minimum frequency:", minimum)
    print("Maximum frequency:", maximum)
    print("Average frequency:", round(average, 2))
    print("Standard deviation:", round(stddev, 2))

    print(
        "Max-to-average frequency ratio:",
        round(maximum / average, 2)
    )

    print(
        "Largest key share (%):",
        round(maximum / total * 100, 2)
    )

    print("\nTop 10 most frequent keys:")

    frequencies.orderBy(
        F.desc("count")
    ).show(10, truncate=False)

    frequencies.unpersist()


profile_key(items, "seller_id")

profile_key(items, "product_id")

profile_key(customers, "customer_state")


items_with_category = items.join(
    F.broadcast(
        products.select(
            "product_id",
            "product_category_name"
        )
    ),
    "product_id",
    "inner"
)

profile_key(
    items_with_category,
    "product_category_name"
)


print("\nDATA SKEW PROFILING COMPLETED")

spark.stop()
