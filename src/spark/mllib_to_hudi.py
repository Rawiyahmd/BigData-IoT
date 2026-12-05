
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("MediPulse-MLlib-Hudi")
    .getOrCreate()
)

# 2. Read MLlib predictions
input_path = "/opt/project/data/mllib/kmeans_predictions"

df = spark.read.parquet(input_path)

# 3. Add ingestion timestamp
df = df.withColumn(
    "ingestion_ts",
    current_timestamp()
)

# 4. Hudi table configuration
hudi_path = "file:///opt/project/data/hudi/mllib_predictions"

hudi_options = {
    "hoodie.table.name": "medical_ml_predictions",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.recordkey.field": "record_id",
    "hoodie.datasource.write.partitionpath.field": "patient_id",
    "hoodie.datasource.write.precombine.field": "ingestion_ts",
    "hoodie.datasource.write.keygenerator.class":
        "org.apache.hudi.keygen.SimpleKeyGenerator"
}

# 5. Write predictions to Hudi
(
    df.write
    .format("hudi")
    .options(**hudi_options)
    .mode("append")
    .save(hudi_path)
)

print("MLlib predictions successfully written to Hudi!")

# 6. Read Hudi table again
hudi_df = (
    spark.read
    .format("hudi")
    .load(hudi_path)
)

print("=== MEDIPULSE ML PREDICTIONS IN HUDI ===")
hudi_df.select(
    "record_id",
    "patient_id",
    "heart_rate",
    "pulse_rate",
    "respiratory_rate",
    "spo2",
    "cluster"
).show(10, truncate=False)

print("=== TOTAL HUDI RECORDS ===")
print(hudi_df.count())

spark.stop()
