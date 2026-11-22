
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MedicalKafkaTest")
    .getOrCreate()
)

print("Spark version:", spark.version)

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "medical_sensors")
    .option("startingOffsets", "earliest")
    .load()
)

print("Kafka connection successful!")
print("Messages received:", df.count())

df.selectExpr("CAST(value AS STRING) AS message").show(5, truncate=False)

spark.stop()
