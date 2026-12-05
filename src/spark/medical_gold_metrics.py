from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    avg,
    min,
    max,
    round
)

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("MediPulse-Gold-Metrics")
    .getOrCreate()
)

# 2. Read Silver Hudi table
silver_path = "file:///opt/project/medical_sensor_silver"

df = (
    spark.read
    .format("hudi")
    .load(silver_path)
)

# 3. Calculate Gold Metrics
gold_metrics = (
    df.groupBy("patient_id")
    .agg(
        count("*").alias("total_records"),

        round(avg("heart_rate"), 2).alias("avg_heart_rate"),
        min("heart_rate").alias("min_heart_rate"),
        max("heart_rate").alias("max_heart_rate"),

        round(avg("pulse_rate"), 2).alias("avg_pulse_rate"),
        round(avg("respiratory_rate"), 2).alias("avg_respiratory_rate"),

        round(avg("spo2"), 2).alias("avg_spo2"),
        min("spo2").alias("min_spo2"),
        max("spo2").alias("max_spo2")
    )
)

# 4. Display Gold Metrics
print("=== MEDIPULSE GOLD METRICS ===")
gold_metrics.show(truncate=False)

# 5. Save Gold Metrics as Parquet
output_path = "/opt/project/data/gold/medical_metrics"

(
    gold_metrics.write
    .mode("overwrite")
    .parquet(output_path)
)

print("Gold Metrics saved successfully!")

spark.stop()