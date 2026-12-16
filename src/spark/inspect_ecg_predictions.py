from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MediPulse-Inspect-ECG-Predictions")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

path = "/app/data/mllib/ecg_random_forest_weighted_with_ids/predictions"
df = spark.read.parquet(path)

required = [
    "record_key",
    "record_id",
    "sample_index",
    "lead",
    "subject_group",
    "label",
    "prediction",
    "probability"
]

missing = [name for name in required if name not in df.columns]
if missing:
    raise ValueError(f"Missing columns: {missing}")

total = df.count()
distinct_keys = df.select("record_key").distinct().count()
null_keys = df.filter(col("record_key").isNull()).count()
duplicate_keys = (
    df.groupBy("record_key")
    .count()
    .filter(col("count") > 1)
    .count()
)

print("===== SAVED PREDICTIONS INSPECTION =====")
print("Columns:", df.columns)
print("Total rows:", total)
print("Distinct record_key:", distinct_keys)
print("Null record_key:", null_keys)
print("Duplicate record_key:", duplicate_keys)
print("Schema:")
df.printSchema()
print("Sample:")
df.select(*required).show(5, truncate=False)

if total != 19398 or distinct_keys != total:
    raise ValueError("Unexpected row count or non-unique record_key.")
if null_keys != 0 or duplicate_keys != 0:
    raise ValueError("Invalid prediction keys.")

print("PARQUET_INSPECTION: PASS")
spark.stop()
