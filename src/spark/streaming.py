from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.functions import avg, window
from pyspark.sql.functions import avg, window


SENSOR_SCHEMA = StructType([
    StructField("record_id", StringType(), False),
    StructField("sensor_id", StringType(), False),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("location", StringType(), True),
    StructField("event_time", StringType(), True)
])

def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("MediPulse-Structured-Streaming")
        .master("local[*]")
        .getOrCreate()
    )
    return spark


def read_sensor_stream(spark, input_path):
    stream_df = (
        spark.readStream
        .schema(SENSOR_SCHEMA)
        .json(input_path)
    )
    return stream_df


def transform_stream(stream_df):
    transformed_df = stream_df.withColumn(
        "event_time",
        to_timestamp(col("event_time"))
    )
    return transformed_df



def calculate_window_metrics(stream_df):
    watermarked_df = stream_df.withWatermark(
        "event_time",
        "10 minutes"
    )

    metrics = (
        watermarked_df
        .groupBy(
            window(col("event_time"), "10 minutes"),
            col("sensor_id")
        )
        .agg(
            avg("temperature").alias("avg_temperature"),
            avg("humidity").alias("avg_humidity")
        )
    )

    return metrics

def start_streaming_query(metrics_df, output_path):
    query = (
        metrics_df.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", output_path)
        .option(
            "checkpointLocation",
            "data/streaming/checkpoint"
        )
        .start()
    )
    return query




if __name__ == "__main__":
    spark = create_spark_session()

    try:
        stream_df = read_sensor_stream(
            spark,
            "data/streaming/input"
        )

        transformed_df = transform_stream(stream_df)

        metrics_df = calculate_window_metrics(
            transformed_df
        )

        query = start_streaming_query(
            metrics_df,
            "data/streaming/output"
        )

        print("Structured Streaming started...")

        query.awaitTermination()

    finally:
        spark.stop()