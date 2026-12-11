import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("MedicalKafkaToHudi")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define medical record schema
schema = StructType([
    StructField("record_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("heart_rate", IntegerType()),
    StructField("pulse_rate", IntegerType()),
    StructField("respiratory_rate", IntegerType()),
    StructField("spo2", IntegerType()),
    StructField("time_seconds", IntegerType()),
    StructField("event_time", StringType()),
    StructField("source", StringType())
])

# 3. Read messages from Kafka
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "medical_sensors")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

# 4. Convert Kafka JSON messages into structured records
medical_stream = (
    kafka_stream
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
    .filter(col("record_id").isNotNull())
)

# 5. Configure Hudi Bronze table
hudi_options = {
    "hoodie.table.name": "medical_sensor_bronze",
    "hoodie.datasource.write.recordkey.field": "record_id",
    "hoodie.datasource.write.precombine.field": "time_seconds",
    "hoodie.datasource.write.partitionpath.field": "patient_id",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.hive_style_partitioning": "true"
}

hudi_path = "s3a://bronze/medical_sensor_bronze"

# 6. Write each micro-batch to Hudi
def write_to_hudi(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Batch {batch_id}: no records")
        return

    (
        batch_df.write
        .format("hudi")
        .options(**hudi_options)
        .mode("append")
        .save(hudi_path)
    )

    print(f"Batch {batch_id} written to Hudi")

# 7. Start streaming
query = (
    medical_stream.writeStream
    .foreachBatch(write_to_hudi)
    .option(
        "checkpointLocation",
        "/opt/spark/checkpoints/medical-kafka-hudi-v2"
    )
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("MEDICAL KAFKA TO HUDI INGESTION COMPLETED!")

spark.stop()
