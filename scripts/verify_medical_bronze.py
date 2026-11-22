
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("VerifyMedicalBronze")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "MedicalMinio2026!")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

path = "s3a://bronze/medical_sensor_bronze"

df = spark.read.format("hudi").load(path)

print("TOTAL MEDICAL RECORDS:")
print(df.count())

print("SAMPLE RECORDS:")
df.select(
    "record_id",
    "patient_id",
    "heart_rate",
    "pulse_rate",
    "respiratory_rate",
    "spo2"
).show(10, truncate=False)

print("PATIENT RECORD COUNTS:")
df.groupBy("patient_id").count().show()

spark.stop()
