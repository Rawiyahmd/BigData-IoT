
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("MediPulseECGPreparation").getOrCreate()

# Reduce Spark logs to show validation results clearly
spark.sparkContext.setLogLevel("ERROR")

data_path = "/app/datasets/processed/mitbih_features.csv"
split_path = "/app/datasets/processed/medipulse_subject_split.csv"

ecg = spark.read.option("header", True).option("inferSchema", True).csv(data_path)
manifest = spark.read.option("header", True).csv(split_path)

df = ecg.join(manifest, on="subject_group", how="inner")

normal = ["N"]
abnormal = ["L", "R", "V", "A", "F", "j", "a", "E", "J", "e", "S"]

df = df.filter(
    col("beat_symbol").isin(normal + abnormal)
)

df = df.withColumn(
    "label",
    when(col("beat_symbol").isin(normal), 0)
    .otherwise(1)
)

# ===== STEP 2: NUMERICAL FEATURES VALIDATION =====

features = [
    "rr_interval",
    "mean_amplitude",
    "std_amplitude",
    "max_amplitude",
    "min_amplitude",
    "peak_to_peak",
    "energy"
]

print("\n===== NUMERICAL FEATURES VALIDATION =====")

for feature in features:
    value = col(feature).cast("double")

    invalid_count = df.filter(
        value.isNull()
        | F.isnan(value)
        | (F.abs(value) == float("inf"))
    ).count()

    print(f"{feature}: {invalid_count} invalid values")

# ===== EXISTING RESULTS =====

print("\n=== FILTERED DATASET ===")
print("Total:", df.count())

print("=== RECORDS BY SPLIT ===")
df.groupBy("split").count().show()

print("=== CLASS DISTRIBUTION ===")
df.groupBy("split", "label").count().orderBy("split", "label").show()

print("=== ORIGINAL SYMBOLS ===")
df.groupBy("beat_symbol", "label").count().orderBy("beat_symbol").show()

spark.stop()
