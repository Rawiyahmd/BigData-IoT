import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MedicalDataValidation")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    tables = {}

    for layer in ["bronze", "silver"]:
        path = f"s3a://{layer}/medical_sensor_{layer}"
        df = spark.read.format("hudi").load(path).cache()
        tables[layer] = df

        total = df.count()
        unique = df.select("record_id").distinct().count()
        patients = df.select("patient_id").distinct().count()
        synthetic = df.filter(
            col("source") == "SYNTHETIC_ACADEMIC_SIMULATION"
        ).count()

        print("\n" + "=" * 50)
        print(f"LAYER: {layer.upper()}")
        print(f"Total records: {total}")
        print(f"Unique records: {unique}")
        print(f"Duplicate records: {total - unique}")
        print(f"Distinct patients: {patients}")
        print(f"Synthetic records: {synthetic}")

        df.groupBy("patient_id").count().show(truncate=False)

    bronze_ids = tables["bronze"].select("record_id").distinct()
    silver_ids = tables["silver"].select("record_id").distinct()

    missing = bronze_ids.join(
        silver_ids, "record_id", "left_anti"
    ).count()

    extra = silver_ids.join(
        bronze_ids, "record_id", "left_anti"
    ).count()

    print(f"Missing records in Silver: {missing}")
    print(f"Extra records in Silver: {extra}")
    fields = [
        "record_id", "patient_id", "heart_rate",
        "pulse_rate", "respiratory_rate", "spo2",
        "time_seconds", "event_time", "source"
    ]

    failures = []

    for layer, df in tables.items():
        nulls = df.filter(
            " OR ".join(f"{field} IS NULL" for field in fields)
        ).count()

        duplicates = df.count() - df.select("record_id").distinct().count()

        print(f"{layer.upper()} rows with null fields: {nulls}")
        print(f"{layer.upper()} duplicate IDs: {duplicates}")

        if nulls != 0 or duplicates != 0:
            failures.append(f"{layer}: data quality failure")

        if df.count() == 0:
            failures.append(f"{layer}: empty table")

    bronze_data = tables["bronze"].select(*fields)
    silver_data = tables["silver"].select(*fields)

    changed_bronze = bronze_data.exceptAll(silver_data).count()
    changed_silver = silver_data.exceptAll(bronze_data).count()

    print("Bronze rows absent or changed in Silver:", changed_bronze)
    print("Silver rows absent or changed in Bronze:", changed_silver)

    if missing or extra or changed_bronze or changed_silver:
        failures.append("Bronze/Silver inconsistency")

    print("Failed checks:", len(failures))

    if failures:
        raise RuntimeError("; ".join(failures))

    print("ALL BRONZE SILVER VALIDATIONS PASSED")

finally:
    spark.stop()

