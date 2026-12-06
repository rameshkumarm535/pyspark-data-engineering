from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Python Worker Test")
    .master("local[2]")
    .getOrCreate()
)

sc = spark.sparkContext

print("STEP 1: Spark Version:", spark.version)

numbers = sc.parallelize([1, 2, 3, 4, 5])

result = numbers.map(lambda x: x * 2).collect()

print("STEP 2: Python Worker Result:", result)

expected = [2, 4, 6, 8, 10]

if result == expected:
    print("STEP 3: PYTHON WORKER TEST SUCCESS")
else:
    print("PYTHON WORKER TEST FAILED")

spark.stop()