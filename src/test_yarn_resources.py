import time
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("OlistYARNResourceVerification")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

print("\n===== RESOURCE VERIFICATION =====")

print("Application ID:", sc.applicationId)

print("Requested executors:",
      sc.getConf().get("spark.executor.instances", "Not set"))

print("Executor memory:",
      sc.getConf().get("spark.executor.memory", "Not set"))

print("Executor cores:",
      sc.getConf().get("spark.executor.cores", "Not set"))

print("\nWaiting for executors to register...")

for attempt in range(30):
    registered = (
        sc._jsc.sc().getExecutorMemoryStatus().size() - 1
    )

    print(
        f"Check {attempt + 1}: "
        f"Registered executors = {registered}",
        flush=True
    )

    if registered >= 2:
        break

    time.sleep(3)

print("\n===== WORKLOAD TEST =====")

data = spark.range(0, 10000000, numPartitions=8)

result = data.selectExpr("sum(id) AS total").collect()

print("Calculation result:", result[0]["total"])

registered = (
    sc._jsc.sc().getExecutorMemoryStatus().size() - 1
)

print("Actual registered executors:", registered)

if registered >= 2:
    print("SUCCESS: Two executors registered.")
else:
    print("WARNING: Fewer than two executors registered.")

spark.stop()
