from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("JVMOnlyTest")
    .master("local[1]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("STEP 1: Spark started:", spark.version)

    # JVM-side operation; does not require a Python worker
    spark.range(1, 6).show()

    print("STEP 2: JVM TEST SUCCESS")

finally:
    spark.stop()