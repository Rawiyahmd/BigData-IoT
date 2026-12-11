import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MedicalBronzeToSilver")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read Bronze
bronze_path = "s3a://bronze/medical_sensor_bronze"
silver_path = "s3a://silver/medical_sensor_silver"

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
    "hoodie.table.name": "medical_sensor_silver",
    "hoodie.datasource.write.recordkey.field": "record_id",
    "hoodie.datasource.write.precombine.field": "time_seconds",
    "hoodie.datasource.write.partitionpath.field": "patient_id",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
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

spark.stop()
