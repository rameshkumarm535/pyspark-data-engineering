import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkDiagnostic")
    .master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.python.worker.reuse", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("TEST 1: Spark started", flush=True)

result = spark.sparkContext.parallelize([1, 2, 3], 1).sum()
print("TEST 2: Calculation result:", result, flush=True)

df = spark.createDataFrame(
    [(1, "Ramesh"), (2, "John"), (3, "David")],
    ["id", "name"]
)

print("TEST 3: DataFrame created", flush=True)

df.collect()
print("TEST 4: DataFrame collect successful", flush=True)

df.show()
print("TEST 5: DataFrame show successful", flush=True)

spark.stop()