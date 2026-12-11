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
    print("VALIDATION COMPLETED")

finally:
    spark.stop()
