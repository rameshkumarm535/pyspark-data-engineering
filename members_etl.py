from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    upper,
    try_to_timestamp,
    concat_ws,
    when,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# --------------------------------------------------
# STEP 1: Create Spark Session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Healthcare Members ETL")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("STEP 1: Spark session created")
print("Spark Version:", spark.version)

# --------------------------------------------------
# STEP 2: Define Source and Target Paths
# --------------------------------------------------

input_path = "data/raw/members/members.csv"

valid_output_path = "data/processed/members/valid"

reject_output_path = "data/processed/members/rejected"

# --------------------------------------------------
# STEP 3: Define Explicit Schema
# --------------------------------------------------

schema = StructType([
    StructField("member_id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("policy_id", StringType(), True),
    StructField("coverage_start_date", StringType(), True),
    StructField("coverage_end_date", StringType(), True),
    StructField("member_status", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip_code", StringType(), True)
])

# --------------------------------------------------
# STEP 4: Read CSV
# --------------------------------------------------

df = (
    spark.read
    .option("header", "true")
    .schema(schema)
    .csv(input_path)
)

print("STEP 2: Source data loaded")

print("Source Record Count:", df.count())

df.show(5, truncate=False)

# --------------------------------------------------
# STEP 5: Clean and Transform
# --------------------------------------------------

for column in df.columns:
    df = df.withColumn(column, trim(col(column)))

df = (
    df
    .withColumn("gender", upper(col("gender")))
    .withColumn("member_status", upper(col("member_status")))
    .withColumn(
        "date_of_birth",
        try_to_timestamp(col("date_of_birth"), lit("yyyy-MM-dd")).cast("date")
    )
    .withColumn(
        "coverage_start_date",
        try_to_timestamp(col("coverage_start_date"), lit("yyyy-MM-dd")).cast("date")
    )
    .withColumn(
        "coverage_end_date",
        try_to_timestamp(col("coverage_end_date"), lit("yyyy-MM-dd")).cast("date")
    )
    .withColumn(
        "full_name",
        concat_ws(" ", col("first_name"), col("last_name"))
    )
)

print("STEP 3: Data transformations completed")

# --------------------------------------------------
# STEP 6: Data Quality Validation
# --------------------------------------------------

df = df.withColumn(
    "reject_reason",
    concat_ws(
        ", ",
        when(
            col("member_id").isNull() | (col("member_id") == ""),
            lit("Missing member_id")
        ),
        when(
            col("policy_id").isNull() | (col("policy_id") == ""),
            lit("Missing policy_id")
        ),
        when(
            col("date_of_birth").isNull(),
            lit("Invalid date_of_birth")
        ),
        when(
            col("coverage_start_date").isNull(),
            lit("Invalid coverage_start_date")
        ),
        when(
            ~col("gender").isin("M", "F"),
            lit("Invalid gender")
        ),
        when(
            ~col("member_status").isin("ACTIVE", "INACTIVE"),
            lit("Invalid member_status")
        ),
        when(
            col("coverage_end_date").isNotNull()
            & (col("coverage_end_date") < col("coverage_start_date")),
            lit("Invalid coverage dates")
        ),
        when(
            ~col("zip_code").rlike("^[0-9]{5}$"),
            lit("Invalid zip_code")
        )
    )
)

valid_df = df.filter(col("reject_reason") == "")

rejected_df = df.filter(col("reject_reason") != "")

print("STEP 4: Data quality validation completed")

print("Valid Records:", valid_df.count())

print("Rejected Records:", rejected_df.count())

# --------------------------------------------------
# STEP 7: Write Valid Data to Parquet
# --------------------------------------------------

(
    valid_df
    .drop("reject_reason")
    .write
    .mode("overwrite")
    .parquet(valid_output_path)
)

print("STEP 5: Valid data written to Parquet")

# --------------------------------------------------
# STEP 8: Write Rejected Data to Parquet
# --------------------------------------------------

(
    rejected_df
    .write
    .mode("overwrite")
    .parquet(reject_output_path)
)

print("STEP 6: Rejected data written to Parquet")

print("ETL PIPELINE COMPLETED SUCCESSFULLY")

spark.stop()