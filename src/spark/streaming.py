
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    avg,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "medical_sensors"
)

OUTPUT_PATH = "/opt/project/data/streaming/medical_metrics"

CHECKPOINT_PATH = (
    "/opt/project/data/streaming/medical_checkpoint"
)


# --------------------------------------------------
# 2. Medical Event Schema
# --------------------------------------------------

MEDICAL_SCHEMA = StructType([
    StructField("record_id", StringType(), False),
    StructField("patient_id", StringType(), False),
    StructField("heart_rate", DoubleType(), True),
    StructField("pulse_rate", DoubleType(), True),
    StructField("respiratory_rate", DoubleType(), True),
    StructField("spo2", DoubleType(), True),
    StructField("time_seconds", DoubleType(), True),
    StructField("event_time", StringType(), True),
    StructField("source", StringType(), True)
])


# --------------------------------------------------
# 3. Spark Session
# --------------------------------------------------

def create_spark_session():
    return (
        SparkSession.builder
        .appName("MediPulse-Medical-Structured-Streaming")
        .getOrCreate()
    )


# --------------------------------------------------
# 4. Read Events from Kafka
# --------------------------------------------------

def read_medical_stream(spark):
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    return kafka_df


# --------------------------------------------------
# 5. Parse JSON Messages
# --------------------------------------------------

def parse_medical_events(kafka_df):
    parsed_df = (
        kafka_df
        .select(
            from_json(
                col("value").cast("string"),
                MEDICAL_SCHEMA
            ).alias("medical")
        )
        .select("medical.*")
    )

    return parsed_df


# --------------------------------------------------
# 6. Clean and Transform Events
# --------------------------------------------------

def clean_medical_stream(df):
    clean_df = (
        df
        .withColumn(
            "heart_rate",
            col("heart_rate").cast("double")
        )
        .withColumn(
            "pulse_rate",
            col("pulse_rate").cast("double")
        )
        .withColumn(
            "respiratory_rate",
            col("respiratory_rate").cast("double")
        )
        .withColumn(
            "spo2",
            col("spo2").cast("double")
        )
        .withColumn(
            "event_time",
            to_timestamp(col("event_time"))
        )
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
    )

    return clean_df


# --------------------------------------------------
# 7. Window-Based Medical Metrics
# --------------------------------------------------

def calculate_window_metrics(stream_df):
    watermarked_df = stream_df.withWatermark(
        "event_time",
        "10 minutes"
    )

    metrics_df = (
        watermarked_df
        .groupBy(
            window(
                col("event_time"),
                "10 minutes"
            ),
            col("patient_id")
        )
        .agg(
            count("*").alias("total_measurements"),
            avg("heart_rate").alias("avg_heart_rate"),
            avg("pulse_rate").alias("avg_pulse_rate"),
            avg("respiratory_rate").alias(
                "avg_respiratory_rate"
            ),
            avg("spo2").alias("avg_spo2")
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("patient_id"),
            col("total_measurements"),
            col("avg_heart_rate"),
            col("avg_pulse_rate"),
            col("avg_respiratory_rate"),
            col("avg_spo2")
        )
    )

    return metrics_df


# --------------------------------------------------
# 8. Start Streaming Query
# --------------------------------------------------

def start_streaming_query(metrics_df):
    query = (
        metrics_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    return query


# --------------------------------------------------
# 9. Main
# --------------------------------------------------

if __name__ == "__main__":
    spark = create_spark_session()

    try:
        print("Starting Medical Structured Streaming...")
        print(f"Kafka server: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Kafka topic: {KAFKA_TOPIC}")

        kafka_df = read_medical_stream(spark)

        medical_events = parse_medical_events(kafka_df)

        clean_events = clean_medical_stream(medical_events)

        medical_metrics = calculate_window_metrics(
            clean_events
        )

        query = start_streaming_query(medical_metrics)

        print("Medical Structured Streaming is running...")
        query.awaitTermination()

    finally:
        spark.stop()
