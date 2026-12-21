from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("OlistSkewJoinValidation")
    .config("spark.sql.shuffle.partitions", "50")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


BASE = "hdfs://namenode:8020/datalake/bench"

EXPECTED_RECORDS = 1988820
TARGET_SIZE = 10000


customers = spark.read.parquet(
    f"{BASE}/customers_scaled"
)

print("\nCUSTOMER SCHEMA")
customers.printSchema()


# ==========================================
# Validate customer data
# ==========================================

stats = customers.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("customer_id").alias(
        "distinct_customer_ids"
    ),
    F.countDistinct("customer_state").alias(
        "distinct_states"
    ),
    F.sum(
        F.when(
            F.col("customer_id").isNull(), 1
        ).otherwise(0)
    ).alias("null_customer_ids"),
    F.sum(
        F.when(
            F.col("customer_state").isNull(), 1
        ).otherwise(0)
    ).alias("null_customer_states")
).first()


print("\nCUSTOMER VALIDATION")

for key, value in stats.asDict().items():
    print(f"{key}: {value}")


assert stats["total_records"] == EXPECTED_RECORDS
assert stats["distinct_customer_ids"] == EXPECTED_RECORDS
assert stats["distinct_states"] == 27
assert stats["null_customer_ids"] == 0
assert stats["null_customer_states"] == 0


# ==========================================
# Create state dimension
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


print("\nSTATE DIMENSION")

state_dimension.orderBy(
    F.desc("state_customer_count")
).show(30, truncate=False)


dimension_count = state_dimension.count()

assert dimension_count == stats["distinct_states"]


# ==========================================
# Expand dimension for salted joins
# ==========================================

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
    .cache()
)


print("\nSALTED DIMENSION SAMPLE")

salted_dimension.orderBy(
    F.desc("state_customer_count"),
    F.asc("salt")
).show(15, truncate=False)


expanded_count = salted_dimension.count()

expected_expansion = state_dimension.agg(
    F.sum("salt_buckets")
).first()[0]

assert expanded_count == expected_expansion


# ==========================================
# Validate salted dimension uniqueness
# ==========================================

duplicate_keys = (
    salted_dimension
    .groupBy("customer_state", "salt")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

assert duplicate_keys == 0


# ==========================================
# Validate salt ranges
# ==========================================

invalid_salts = (
    salted_dimension
    .filter(
        (F.col("salt") < 0)
        | (
            F.col("salt")
            >= F.col("salt_buckets")
        )
        | F.col("salt").isNull()
    )
    .count()
)

assert invalid_salts == 0


# ==========================================
# Verify expansion for each state
# ==========================================

expansion_check = (
    salted_dimension
    .groupBy(
        "customer_state",
        "salt_buckets"
    )
    .count()
    .filter(
        F.col("count") != F.col("salt_buckets")
    )
    .count()
)

assert expansion_check == 0


# ==========================================
# Final validation results
# ==========================================

print("\n" + "=" * 60)
print("SKEW JOIN VALIDATION RESULTS")
print("=" * 60)

print("Customer records:", stats["total_records"])
print("Original dimension rows:", dimension_count)
print("Expanded dimension rows:", expanded_count)
print("Expected expanded rows:", expected_expansion)
print("Target salted key size:", TARGET_SIZE)
print("Duplicate salted dimension keys:", duplicate_keys)
print("Invalid salt values:", invalid_salts)
print("Incorrect state expansions:", expansion_check)

print(
    "Dimension expansion factor:",
    round(expanded_count / dimension_count, 2)
)

print("\nALL SKEW JOIN VALIDATION CHECKS PASSED")

salted_dimension.unpersist()
state_dimension.unpersist()

spark.stop()
