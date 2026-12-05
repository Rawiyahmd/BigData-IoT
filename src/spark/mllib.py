
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

# 1. Create Spark Session
with open("/opt/project/credentials.json") as f:
    credentials = json.load(f)

spark = (
    SparkSession.builder
    .appName("MediPulse-MLlib-KMeans")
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

# 2. Read Silver Hudi data
silver_path = "s3a://silver/medical_sensor_silver/patient_id=*/"

df = spark.read.parquet(silver_path)

# 3. Select numerical features
features = [
    "heart_rate",
    "pulse_rate",
    "respiratory_rate",
    "spo2"
]

data = df.select(
    "record_id",
    "patient_id",
    *features
).dropna()

# 4. Convert features into a vector
assembler = VectorAssembler(
    inputCols=features,
    outputCol="raw_features"
)

assembled_data = assembler.transform(data)

# 5. Normalize features
scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withMean=True,
    withStd=True
)

scaler_model = scaler.fit(assembled_data)
scaled_data = scaler_model.transform(assembled_data)

# 6. Apply K-Means clustering
kmeans = KMeans(
    featuresCol="features",
    predictionCol="cluster",
    k=3,
    seed=42
)

model = kmeans.fit(scaled_data)
predictions = model.transform(scaled_data)

# 7. Display predictions
print("=== MEDIPULSE K-MEANS PREDICTIONS ===")

predictions.select(
    "record_id",
    "patient_id",
    "heart_rate",
    "pulse_rate",
    "respiratory_rate",
    "spo2",
    "cluster"
).show(20, truncate=False)

# 8. Count records in each cluster
print("=== RECORDS PER CLUSTER ===")

predictions.groupBy("cluster").agg(
    count("*").alias("total_records")
).orderBy("cluster").show()

# 9. Save predictions
output_path = "/opt/project/data/mllib/kmeans_predictions"

(
    predictions.select(
        "record_id",
        "patient_id",
        *features,
        "cluster"
    )
    .write
    .mode("overwrite")
    .parquet(output_path)
)

print("K-Means results saved successfully!")

spark.stop()
