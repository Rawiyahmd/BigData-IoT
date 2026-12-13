import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, countDistinct

start = time.perf_counter()

profile = os.environ["LOAD_PROFILE"]

profiles = {
    "1k": (1000, 10, 58),
    "10k": (10000, 50, 588)
}

if profile not in profiles:
    raise ValueError("Invalid load profile")

expected_records, expected_patients, expected_alerts = profiles[profile]

bronze_path = f"s3a://bronze/medical_sensor_bronze_load_test_{profile}"
silver_path = f"s3a://silver/medical_sensor_silver_load_test_{profile}"

spark = (
    SparkSession.builder
    .appName("MediPulseLoadValidation")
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

fields = [
    "record_id", "patient_id", "heart_rate",
    "pulse_rate", "respiratory_rate", "spo2",
    "time_seconds", "event_time", "source"
]

def validate(df, name):
    timer = time.perf_counter()

    stats = df.agg(
        count("*").alias("total"),
        countDistinct("record_id").alias("unique_ids"),
        countDistinct("patient_id").alias("patients")
    ).first()

    total = stats["total"]
    unique = stats["unique_ids"]
    patients = stats["patients"]
    duplicates = total - unique

    missing_fields = df.filter(
        " OR ".join(f"{field} IS NULL" for field in fields)
    ).count()

    invalid_source = df.filter(
        col("source").isNull() |
        (col("source") != "SYNTHETIC_LOAD_TEST")
    ).count()

    alerts = df.filter(
        (col("heart_rate") > 120) |
        (col("heart_rate") < 50) |
        (col("spo2") < 90) |
        (col("respiratory_rate") > 30)
    ).count()

    distribution = df.groupBy("patient_id").count()

    unbalanced = distribution.filter(
        col("count") != expected_records // expected_patients
    ).count()

    print("=" * 60)
    print(name, "VALIDATION")
    print("Total records:", total)
    print("Unique IDs:", unique)
    print("Duplicate or null IDs:", duplicates)
    print("Distinct patients:", patients)
    print("Missing fields:", missing_fields)
    print("Invalid sources:", invalid_source)
    print("Synthetic alerts:", alerts)
    print("Unbalanced patients:", unbalanced)
    print("Validation seconds:", round(time.perf_counter() - timer, 3))

    assert total == expected_records, "Unexpected record count"
    assert unique == expected_records, "Unexpected unique ID count"
    assert duplicates == 0, "Duplicate or null IDs detected"
    assert patients == expected_patients, "Unexpected patient count"
    assert missing_fields == 0, "Missing fields detected"
    assert invalid_source == 0, "Invalid source detected"
    assert alerts == expected_alerts, "Unexpected alert count"
    assert unbalanced == 0, "Invalid patient distribution"

try:
    bronze = spark.read.format("hudi").load(bronze_path).select(*fields)
    silver = spark.read.format("hudi").load(silver_path).select(*fields)

    validate(bronze, "BRONZE")
    validate(silver, "SILVER")

    missing = bronze.select("record_id").join(
        silver.select("record_id"), "record_id", "left_anti"
    ).count()

    extra = silver.select("record_id").join(
        bronze.select("record_id"), "record_id", "left_anti"
    ).count()

    reference_path = os.environ["LOAD_REFERENCE_JSONL"]
    reference = spark.read.schema(bronze.schema).json(reference_path)

    assert reference.count() == expected_records
    assert reference.select("record_id").distinct().count() == expected_records

    print("=" * 60)
    print("Missing Silver records:", missing)
    print("Extra Silver records:", extra)

    assert missing == 0, "Records lost between Bronze and Silver"
    assert extra == 0, "Unexpected Silver records"

    for name, df in [("BRONZE", bronze), ("SILVER", silver)]:
        missing_ref = reference.select(*fields).exceptAll(df).count()
        extra_ref = df.exceptAll(reference.select(*fields)).count()

        print(name, "Missing or changed reference rows:", missing_ref)
        print(name, "Extra or changed reference rows:", extra_ref)

        assert missing_ref == 0
        assert extra_ref == 0

    print("Total validation seconds:", round(time.perf_counter() - start, 3))
    print("ALL LOAD TEST LAKEHOUSE VALIDATIONS PASSED")

finally:
    spark.stop()
