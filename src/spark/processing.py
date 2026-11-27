from pyspark.sql import SparkSession  # type: ignore[reportMissingImports]
from pyspark.sql.functions import (  # type: ignore[reportMissingImports]
    col,
    avg,
    max,
    min,
    count,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)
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
        .appName("MediPulse-Sensor-Processing")
        .master("local[*]")
        .getOrCreate()
    )

    return spark

def load_sensor_data(spark, file_path):
    df = (
        spark.read
        .schema(SENSOR_SCHEMA)
        .json(file_path)
    )

    return df

def clean_sensor_data(df):
    clean_df = df.dropna(
        subset=[
            "record_id",
            "sensor_id",
            "temperature",
            "humidity",
            "location",
            "event_time"
        ]
    )

    return clean_df

def transform_event_time(df):
    transformed_df = df.withColumn(
        "event_time",
        to_timestamp(col("event_time"))
    )

    return transformed_df

def calculate_global_metrics(df):
    metrics = df.agg(
        avg("temperature").alias("avg_temperature"),
        max("temperature").alias("max_temperature"),
        min("temperature").alias("min_temperature"),
        avg("humidity").alias("avg_humidity"),
        count("*").alias("total_measurements")
    )

    return metrics

def calculate_sensor_metrics(df):
    metrics = df.groupBy("sensor_id").agg(
        avg("temperature").alias("avg_temperature"),
        max("temperature").alias("max_temperature"),
        min("temperature").alias("min_temperature"),
        avg("humidity").alias("avg_humidity"),
        count("*").alias("measurements")
    )

    return metrics

def calculate_location_metrics(df):
    metrics = df.groupBy("location").agg(
        avg("temperature").alias("avg_temperature"),
        max("temperature").alias("max_temperature"),
        min("temperature").alias("min_temperature"),
        avg("humidity").alias("avg_humidity"),
        count("*").alias("measurements")
    )

    return metrics

def save_gold_data(df, output_path):
    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Gold dataset saved: {output_path}")


def inspect_data(df):
    print("===== SENSOR DATA SCHEMA =====")
    df.printSchema()

    print("===== FIRST 5 RECORDS =====")
    df.show(5, truncate=False)

    print("===== TOTAL RECORDS =====")
    print(df.count())


if __name__ == "__main__":
    spark = create_spark_session()

    try:
        df = load_sensor_data(
            spark,
            "sensor_data.jsonl"
        )


        clean_df = clean_sensor_data(df)
        clean_df = transform_event_time(clean_df)
        clean_df.createOrReplaceTempView("sensors")
        print("===== SQL: AVERAGE TEMPERATURE BY SENSOR =====")
        spark.sql("""
            SELECT
                sensor_id,
                AVG(temperature) AS avg_temperature
            FROM sensors
            GROUP BY sensor_id
            ORDER BY sensor_id
        """).show(truncate=False)
        print("===== SQL: AVERAGE TEMPERATURE BY LOCATION =====")
        spark.sql("""
            SELECT
                location,
                AVG(temperature) AS avg_temperature
            FROM sensors
            GROUP BY location
            ORDER BY location
        """).show(truncate=False)
        print("===== SQL: HIGH-TEMPERATURE MEASUREMENTS =====")
        spark.sql("""
            SELECT *
            FROM sensors
            WHERE temperature > 35
            ORDER BY temperature DESC
        """).show(truncate=False)
        inspect_data(clean_df)
        print("===== GLOBAL METRICS =====")
        calculate_global_metrics(clean_df).show(truncate=False)
        sensor_metrics = calculate_sensor_metrics(clean_df)

        print("===== SENSOR METRICS =====")
        sensor_metrics.show(truncate=False)

        save_gold_data(
            sensor_metrics,
            "data/gold/sensor_metrics"
        )
        
        location_metrics = calculate_location_metrics(clean_df)

        print("===== LOCATION METRICS =====")
        location_metrics.show(truncate=False)

        save_gold_data(
            location_metrics,
            "data/gold/location_metrics"
        )


    finally:
        if spark is not None:
            spark.stop()