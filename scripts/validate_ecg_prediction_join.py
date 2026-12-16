from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws

spark = (
    SparkSession.builder
    .appName("MediPulse-Validate-Predictions-Join")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

source = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv("/app/datasets/processed/mitbih_features.csv")
)

predictions = spark.read.parquet(
    "/app/data/mllib/ecg_random_forest_weighted_with_ids/predictions"
)

keys = ["record_id", "sample_index", "lead"]

source_keyed = source.withColumn(
    "record_key_check",
    concat_ws(
        ":",
        col("record_id").cast("string"),
        col("sample_index").cast("string"),
        col("lead")
    )
)

source_duplicates = (
    source_keyed.groupBy("record_key_check")
    .count().filter(col("count") > 1).count()
)

joined = predictions.join(
    source.select(*keys, "beat_symbol"),
    on=keys,
    how="left"
)

total = joined.count()
missing_symbols = joined.filter(col("beat_symbol").isNull()).count()
distinct_keys = joined.select("record_key").distinct().count()

print("SOURCE ROWS:", source.count())
print("SOURCE DUPLICATE KEYS:", source_duplicates)
print("PREDICTION ROWS:", predictions.count())
print("JOINED ROWS:", total)
print("MISSING BEAT SYMBOLS:", missing_symbols)
print("DISTINCT PREDICTION KEYS:", distinct_keys)

joined.select(
    "record_key", "record_id", "sample_index",
    "lead", "beat_symbol", "label", "prediction"
).show(5, truncate=False)

if source_duplicates != 0:
    raise ValueError("Duplicate source keys detected.")
if total != 19398 or missing_symbols != 0 or distinct_keys != total:
    raise ValueError("Join validation failed.")

print("PREDICTION_JOIN_VALIDATION: PASS")
spark.stop()
