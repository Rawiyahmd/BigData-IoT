import os
import time

profile = os.environ["LOAD_PROFILE"]

if profile not in ("1k", "10k"):
    raise ValueError("Invalid load test profile")

table_name = f"medical_sensor_silver_load_test_{profile}"

start_time = time.perf_counter()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MedicalBronzeToSilverLoadTest")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read Bronze
bronze_path = f"s3a://bronze/medical_sensor_bronze_load_test_{profile}"
silver_path = f"s3a://silver/{table_name}"

df = spark.read.format("hudi").load(bronze_path)

# Basic data quality checks
clean_df = (
    df.filter(col("record_id").isNotNull())
      .filter(col("patient_id").isNotNull())
      .filter(col("heart_rate").isNotNull())
      .filter(col("spo2").isNotNull())
      .dropDuplicates(["record_id"])
)

print("Bronze records:", df.count())
print("Silver records:", clean_df.count())

# Write Silver Hudi table
hudi_options = {
    "hoodie.table.name": table_name,
    "hoodie.datasource.write.recordkey.field": "record_id",
    "hoodie.datasource.write.precombine.field": "time_seconds",
    "hoodie.datasource.write.partitionpath.field": "patient_id",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.upsert.shuffle.parallelism": "4",
    "hoodie.insert.shuffle.parallelism": "4",
    "hoodie.datasource.write.hive_style_partitioning": "true"
}

(
    clean_df.write
    .format("hudi")
    .options(**hudi_options)
    .mode("append")
    .save(silver_path)
)

print("Silver Hudi table created successfully!")

print("Load profile:", profile)
print("Bronze table:", bronze_path)
print("Silver table:", silver_path)
print("Duration seconds:", round(time.perf_counter() - start_time, 3))

spark.stop()

