from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MediPulseSplitInspection").getOrCreate()

split_df = spark.read.option("header", True).option("inferSchema", False).csv(
    "/app/datasets/processed/medipulse_subject_split.csv"
)

print("=== SPLIT MANIFEST SCHEMA ===")
split_df.printSchema()

print("=== SPLIT MANIFEST ROWS ===")
print(split_df.count())

print("=== SPLIT DISTRIBUTION ===")
split_df.groupBy("split").count().show()

print("=== ALL SUBJECT GROUPS ===")
split_df.orderBy("subject_group").show(50, truncate=False)

spark.stop()
