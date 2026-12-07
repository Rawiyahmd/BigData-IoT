import os
from pyspark.sql.functions import (
    col, when, concat_ws, current_timestamp, lit
)
from streaming import (
    create_spark_session,
    parse_medical_events,
    clean_medical_stream
)

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "medical_alerts_test"
)

OUTPUT_PATH = os.getenv(
    "ALERT_OUTPUT_PATH",
    "/opt/project/data/alerts/medical_alerts"
)

CHECKPOINT_PATH = os.getenv(
    "ALERT_CHECKPOINT_PATH",
    "/opt/project/data/checkpoints/medical_alerts"
)

STREAM_MODE = os.getenv("STREAM_MODE", "test")


def configure_s3(spark):
    config = spark.sparkContext._jsc.hadoopConfiguration()

    config.set(
        "fs.s3a.endpoint",
        os.getenv("S3_ENDPOINT", "http://minio:9000")
    )

    config.set(
        "fs.s3a.access.key",
        os.environ["MINIO_ROOT_USER"]
    )

    config.set(
        "fs.s3a.secret.key",
        os.environ["MINIO_ROOT_PASSWORD"]
    )

    config.set("fs.s3a.path.style.access", "true")
    config.set("fs.s3a.connection.ssl.enabled", "false")

    config.set(
        "fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )


def detect_alerts(df):
    alerts = df.withColumn(
        "alert_type",
        concat_ws(
            ", ",
            when(col("heart_rate") > 120,
                 lit("HIGH_HEART_RATE")),
            when(col("heart_rate") < 50,
                 lit("LOW_HEART_RATE")),
            when(col("spo2") < 90,
                 lit("LOW_SPO2")),
            when(col("respiratory_rate") > 30,
                 lit("HIGH_RESPIRATORY_RATE"))
        )
    )

    return (
        alerts.filter(col("alert_type") != "")
        .withColumn("alert_timestamp", current_timestamp())
        .withColumn("alert_context", lit("ACADEMIC_SIMULATION"))
    )


if __name__ == "__main__":

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        if (
            OUTPUT_PATH.startswith("s3a://")
            or CHECKPOINT_PATH.startswith("s3a://")
        ):
            configure_s3(spark)

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
        )

        medical_events = parse_medical_events(kafka_df)
        clean_events = clean_medical_stream(medical_events)
        alerts = detect_alerts(clean_events)

        writer = (
            alerts.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", OUTPUT_PATH)
            .option("checkpointLocation", CHECKPOINT_PATH)
        )

        if STREAM_MODE == "continuous":
            writer = writer.trigger(processingTime="10 seconds")
        elif STREAM_MODE == "test":
            writer = writer.trigger(availableNow=True)
        else:
            raise ValueError("Invalid STREAM_MODE")

        query = writer.start()

        print("Medical alert processing started...")
        print("Mode:", STREAM_MODE)
        print("Kafka topic:", KAFKA_TOPIC)
        print("Output:", OUTPUT_PATH)
        print("Checkpoint:", CHECKPOINT_PATH)

        query.awaitTermination()

        print("Medical alert processing completed!")

    finally:
        spark.stop()
