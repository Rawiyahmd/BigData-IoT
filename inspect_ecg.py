from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MediPulseECGInspection").getOrCreate()

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/app/datasets/processed/mitbih_features.csv")
)

print("=== ECG DATASET SCHEMA ===")
df.printSchema()

print("=== TOTAL RECORDS ===")
print(df.count())

print("=== FIRST 5 RECORDS ===")
df.show(5, truncate=False)

print("=== DATASET COLUMNS ===")
print(df.columns)

spark.stop()
