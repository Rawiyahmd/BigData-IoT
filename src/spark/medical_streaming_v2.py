import os

from pyspark.sql.functions import col, window, avg, count

from streaming import (
    create_spark_session,
    parse_medical_events,
    clean_medical_stream
)

from medical_alerts import configure_s3

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "medical_sensors"
)

OUTPUT_PATH = os.getenv(
    "METRICS_OUTPUT_PATH",
    "s3a://gold/medical_streaming_metrics_v2"
)

CHECKPOINT_PATH = os.getenv(
    "METRICS_CHECKPOINT_PATH",
    "/opt/project/data/checkpoints/medical_metrics_v2"
)

STREAM_MODE = os.getenv("STREAM_MODE", "test")


def calculate_metrics(df):
    return (
        df.withWatermark("event_time", "30 seconds")
        .groupBy(
            window(col("event_time"), "30 seconds"),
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


if __name__ == "__main__":
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    try:
        configure_s3(spark)

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
        )

        events = clean_medical_stream(
            parse_medical_events(kafka_df)
        )

        metrics = calculate_metrics(events)

        writer = (
            metrics.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", OUTPUT_PATH)
            .option("checkpointLocation", CHECKPOINT_PATH)
        )

        if STREAM_MODE == "test":
            writer = writer.trigger(availableNow=True)
        elif STREAM_MODE == "continuous":
            writer = writer.trigger(processingTime="10 seconds")
        else:
            raise ValueError("Invalid STREAM_MODE")

        query = writer.start()

        print("MEDICAL METRICS STREAMING STARTED")
        print("Mode:", STREAM_MODE)
        print("Output:", OUTPUT_PATH)
        print("Checkpoint:", CHECKPOINT_PATH)

        query.awaitTermination()

        print("MEDICAL METRICS STREAMING COMPLETED")

    finally:
        spark.stop()
