from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, countDistinct, count, when, trim,
    row_number, coalesce, first, lit
)
from pyspark.sql.window import Window

# 1. Initialize Spark
spark = (
    SparkSession.builder
    .appName("HealthcareProviderCleansing")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Starting PySpark Provider Cleansing")

# 2. Read raw CSV
input_path = "data/raw/providers/providers.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(input_path)
)

print("Raw record count:", df.count())

# 3. Standardize empty strings
for column_name in df.columns:
    df = df.withColumn(
        column_name,
        when(
            trim(col(column_name)) == "",
            None
        ).otherwise(trim(col(column_name)))
    )

# 4. Identify provider IDs with conflicting NPIs
conflicts = (
    df.groupBy("provider_id")
    .agg(countDistinct("npi").alias("npi_count"))
    .filter(col("npi_count") > 1)
    .select("provider_id")
)

df = df.join(conflicts, "provider_id", "left")

# 5. Recover missing provider names only when
# exactly one distinct non-null name exists
name_summary = (
    df.groupBy("provider_id")
    .agg(
        countDistinct("provider_name").alias("name_count"),
        first("provider_name", ignorenulls=True).alias("valid_name")
    )
)

df = df.join(name_summary, "provider_id", "left")

df = df.withColumn(
    "provider_name",
    when(
        (col("provider_name").isNull()) &
        (col("name_count") == 1),
        col("valid_name")
    ).otherwise(col("provider_name"))
)

# 6. Define valid US state codes
valid_states = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT",
    "DE", "FL", "GA", "HI", "ID", "IL", "IN",
    "IA", "KS", "KY", "LA", "ME", "MD", "MA",
    "MI", "MN", "MS", "MO", "MT", "NE", "NV",
    "NH", "NJ", "NM", "NY", "NC", "ND", "OH",
    "OK", "OR", "PA", "RI", "SC", "SD", "TN",
    "TX", "UT", "VT", "VA", "WA", "WV", "WI"
]

# 7. Apply quality rules
df = df.withColumn(
    "reject_reason",
    when(
        col("npi_count") > 1,
        lit("Conflicting NPI")
    )
    .when(
        ~col("npi").rlike("^[0-9]{10}$") | col("npi").isNull(),
        lit("Invalid NPI")
    )
    .when(
        ~col("state").isin(valid_states) | col("state").isNull(),
        lit("Invalid State")
    )
    .when(
        col("provider_name").isNull(),
        lit("Missing Provider Name")
    )
)

# 8. Split clean and rejected data
rejected = df.filter(col("reject_reason").isNotNull())

cleaned = df.filter(col("reject_reason").isNull())

# 9. Remove exact duplicates
source_columns = [
    "provider_id",
    "provider_name",
    "npi",
    "provider_type",
    "specialty",
    "state",
    "network_status",
    "effective_date",
    "termination_date"
]

cleaned = cleaned.dropDuplicates(source_columns)

# 10. Remove temporary columns
cleaned = cleaned.select(*source_columns)

# 11. Save outputs in Parquet format
clean_path = "data/processed/providers_pyspark"
reject_path = "data/rejected/providers_pyspark"

cleaned.write.mode("overwrite").parquet(clean_path)

rejected.write.mode("overwrite").parquet(reject_path)

# 12. Display reconciliation report
print("\n========== PYSPARK CLEANSING REPORT ==========")

print("Raw records:", df.count())
print("Clean records:", cleaned.count())
print("Rejected records:", rejected.count())

print("\nRejected reasons:")
rejected.groupBy("reject_reason").count().show()

print("\nPySpark cleansing completed!")

spark.stop()