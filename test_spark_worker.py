import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["PYTHONFAULTHANDLER"] = "1"
os.environ["PYTHONUNBUFFERED"] = "1"

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("PythonWorkerTest")
    .master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.python.use.daemon", "false")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.python.worker.reuse", "false")
    .config("spark.executorEnv.PYTHONFAULTHANDLER", "1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("INFO")

print("Spark started:", spark.version, flush=True)
print("Python executable:", sys.executable, flush=True)

try:
    result = (
        spark.sparkContext
        .parallelize([10, 20, 30], 1)
        .map(lambda x: x * 2)
        .collect()
    )

    print("WORKER TEST SUCCESS:", result, flush=True)

except Exception as e:
    print("WORKER TEST FAILED:", repr(e), flush=True)

finally:
    spark.stop()