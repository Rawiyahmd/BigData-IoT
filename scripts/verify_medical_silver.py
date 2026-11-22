
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("VerifyMedicalSilver")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "MedicalMinio2026!")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

path = "s3a://silver/medical_sensor_silver"

df = spark.read.format("hudi").load(path)

print("SILVER TOTAL RECORDS:", df.count())

print("SAMPLE CLEAN RECORDS:")
df.select(
    "record_id",
    "patient_id",
    "heart_rate",
    "pulse_rate",
    "respiratory_rate",
    "spo2"
).show(10, truncate=False)

print("DATA QUALITY CHECK:")
print("Null record IDs:", df.filter("record_id IS NULL").count())
print("Null patient IDs:", df.filter("patient_id IS NULL").count())

spark.stop()
