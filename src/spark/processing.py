
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    avg,
    min as spark_min,
    max as spark_max,
    count,
    countDistinct,
    to_timestamp
)


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

SILVER_PATH = "s3a://silver/medical_sensor_silver/patient_id=*/"
GOLD_PATH = "/opt/project/data/gold/medical_metrics"


# --------------------------------------------------
# 2. Spark Session
# --------------------------------------------------

def create_spark_session():
    with open("/opt/project/credentials.json") as f:
        credentials = json.load(f)

    return (
        SparkSession.builder
        .appName("MediPulse-Medical-Processing")
        .config("spark.hadoop.fs.s3a.endpoint", credentials["url"])
        .config("spark.hadoop.fs.s3a.access.key", credentials["accessKey"])
        .config("spark.hadoop.fs.s3a.secret.key", credentials["secretKey"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .getOrCreate()
    )


# --------------------------------------------------
# 3. Read Medical Silver Hudi Dataset
# --------------------------------------------------

def load_medical_data(spark, input_path):
    return spark.read.parquet(input_path)


# --------------------------------------------------
# 4. Data Cleaning and Transformation
# --------------------------------------------------

def clean_medical_data(df):
    required_columns = [
        "record_id",
        "patient_id",
        "heart_rate",
        "pulse_rate",
        "respiratory_rate",
        "spo2",
        "event_time"
    ]

    missing_columns = [
        name for name in required_columns
        if name not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    clean_df = (
        df
        .withColumn("heart_rate", col("heart_rate").cast("double"))
        .withColumn("pulse_rate", col("pulse_rate").cast("double"))
        .withColumn(
            "respiratory_rate",
            col("respiratory_rate").cast("double")
        )
        .withColumn("spo2", col("spo2").cast("double"))
        .withColumn("event_time", to_timestamp(col("event_time")))
        .dropna(
            subset=[
                "record_id",
                "patient_id",
                "heart_rate",
                "pulse_rate",
                "respiratory_rate",
                "spo2",
                "event_time"
            ]
        )
        .dropDuplicates(["record_id"])
    )

    return clean_df


# --------------------------------------------------
# 5. Data Inspection
# --------------------------------------------------

def inspect_data(df):
    print("\n========== MEDICAL DATA SCHEMA ==========")
    df.printSchema()

    print("\n========== FIRST 10 RECORDS ==========")
    df.show(10, truncate=False)

    print("\n========== DATA QUALITY ==========")
    print(f"Total records: {df.count()}")
    print(f"Distinct patients: {df.select('patient_id').distinct().count()}")
    print(f"Distinct records: {df.select('record_id').distinct().count()}")


# --------------------------------------------------
# 6. Global Medical Metrics
# --------------------------------------------------

def calculate_global_metrics(df):
    return df.agg(
        count("*").alias("total_records"),
        countDistinct("patient_id").alias("total_patients"),
        avg("heart_rate").alias("avg_heart_rate"),
        avg("pulse_rate").alias("avg_pulse_rate"),
        avg("respiratory_rate").alias("avg_respiratory_rate"),
        avg("spo2").alias("avg_spo2")
    )


# --------------------------------------------------
# 7. Medical Metrics by Patient
# --------------------------------------------------

def calculate_patient_metrics(df):
    return (
        df.groupBy("patient_id")
        .agg(
            count("*").alias("total_measurements"),
            avg("heart_rate").alias("avg_heart_rate"),
            spark_min("heart_rate").alias("min_heart_rate"),
            spark_max("heart_rate").alias("max_heart_rate"),
            avg("pulse_rate").alias("avg_pulse_rate"),
            avg("respiratory_rate").alias("avg_respiratory_rate"),
            avg("spo2").alias("avg_spo2"),
            spark_min("spo2").alias("min_spo2"),
            spark_max("spo2").alias("max_spo2")
        )
    )


# --------------------------------------------------
# 8. Spark SQL Analysis
# --------------------------------------------------

def run_medical_sql(spark, df):
    df.createOrReplaceTempView("medical_sensors")

    print("\n========== SQL: PATIENT SUMMARY ==========")
    spark.sql("""
        SELECT
            patient_id,
            COUNT(*) AS total_measurements,
            ROUND(AVG(heart_rate), 2) AS avg_heart_rate,
            ROUND(AVG(pulse_rate), 2) AS avg_pulse_rate,
            ROUND(AVG(respiratory_rate), 2) AS avg_respiratory_rate,
            ROUND(AVG(spo2), 2) AS avg_spo2
        FROM medical_sensors
        GROUP BY patient_id
        ORDER BY patient_id
    """).show(truncate=False)

    print("\n========== SQL: MEDICAL MEASUREMENTS ==========")
    spark.sql("""
        SELECT
            patient_id,
            event_time,
            heart_rate,
            pulse_rate,
            respiratory_rate,
            spo2
        FROM medical_sensors
        ORDER BY event_time DESC
        LIMIT 10
    """).show(truncate=False)


# --------------------------------------------------
# 9. Save Gold Metrics
# --------------------------------------------------

def save_gold_data(df, output_path):
    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"\nGold metrics saved to: {output_path}")


# --------------------------------------------------
# 10. Main
# --------------------------------------------------

if __name__ == "__main__":
    spark = create_spark_session()

    try:
        print("Reading Medical Silver Hudi dataset...")

        raw_df = load_medical_data(spark, SILVER_PATH)

        print("Cleaning medical data...")
        medical_df = clean_medical_data(raw_df)

        inspect_data(medical_df)

        run_medical_sql(spark, medical_df)

        print("\n========== GLOBAL METRICS ==========")
        calculate_global_metrics(medical_df).show(truncate=False)

        print("\n========== PATIENT METRICS ==========")
        patient_metrics = calculate_patient_metrics(medical_df)
        patient_metrics.show(truncate=False)

        save_gold_data(patient_metrics, GOLD_PATH)

        print("\nMedical Spark processing completed successfully.")

    finally:
        spark.stop()
