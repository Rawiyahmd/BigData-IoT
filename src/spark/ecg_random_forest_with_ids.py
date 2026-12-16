from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, concat_ws
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

spark = (
    SparkSession.builder
    .appName("MediPulse-ECG-RandomForest-Weighted-With-IDs")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

data_path = "/app/datasets/processed/mitbih_features.csv"
split_path = "/app/datasets/processed/medipulse_subject_split.csv"
output_path = Path("/app/data/mllib/ecg_random_forest_weighted_with_ids")

# Protect existing results: never overwrite this output.
if output_path.exists():
    raise FileExistsError(
        f"Output already exists: {output_path}. "
        "Choose a new output folder before running."
    )

ecg = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(data_path)
)
manifest = spark.read.option("header", True).csv(split_path)

normal = ["N"]
abnormal = ["L", "R", "V", "A", "F", "j", "a", "E", "J", "e", "S"]

df = ecg.join(manifest, on="subject_group", how="inner")
df = df.filter(col("beat_symbol").isin(normal + abnormal))

df = df.withColumn(
    "label",
    when(col("beat_symbol").isin(normal), 0.0).otherwise(1.0)
)

# Keep the original beat identifiers throughout the ML pipeline.
df = df.withColumn(
    "record_key",
    concat_ws(
        ":",
        col("record_id").cast("string"),
        col("sample_index").cast("string"),
        col("lead")
    )
)

key_fields = ["record_id", "sample_index", "lead", "record_key"]

null_keys = df.filter(
    col("record_id").isNull()
    | col("sample_index").isNull()
    | col("lead").isNull()
    | (col("record_key") == "")
).count()

duplicate_keys = (
    df.groupBy("record_key")
    .count()
    .filter(col("count") > 1)
    .count()
)

if null_keys != 0 or duplicate_keys != 0:
    raise ValueError(
        f"Invalid keys: null_keys={null_keys}, "
        f"duplicate_keys={duplicate_keys}"
    )

features = [
    "rr_interval",
    "mean_amplitude",
    "std_amplitude",
    "max_amplitude",
    "min_amplitude",
    "peak_to_peak",
    "energy"
]

assembler = VectorAssembler(
    inputCols=features,
    outputCol="features",
    handleInvalid="error"
)

data = assembler.transform(df).select(
    "record_key",
    "record_id",
    "sample_index",
    "lead",
    "subject_group",
    "split",
    "label",
    "features"
)

train = data.filter(col("split") == "train")
test = data.filter(col("split") == "test")

train_count = train.count()
test_count = test.count()

class_counts = {
    row["label"]: row["count"]
    for row in train.groupBy("label").count().collect()
}

normal_count = class_counts.get(0.0, 0)
abnormal_count = class_counts.get(1.0, 0)

if normal_count == 0 or abnormal_count == 0:
    raise ValueError("Both classes must exist in training data.")

total_train = normal_count + abnormal_count
normal_weight = total_train / (2.0 * normal_count)
abnormal_weight = total_train / (2.0 * abnormal_count)

train = train.withColumn(
    "class_weight",
    when(col("label") == 0.0, lit(normal_weight))
    .otherwise(lit(abnormal_weight))
)

rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    predictionCol="prediction",
    weightCol="class_weight",
    numTrees=100,
    maxDepth=10,
    seed=42
)

model = rf.fit(train)
predictions = model.transform(test)

result = predictions.select(
    "record_key",
    "record_id",
    "sample_index",
    "lead",
    "subject_group",
    "label",
    "prediction",
    "probability"
)

prediction_count = result.count()
distinct_keys = result.select("record_key").distinct().count()

if prediction_count != test_count:
    raise ValueError("Prediction count does not match test count.")

if distinct_keys != prediction_count:
    raise ValueError("Prediction record_key values are not unique.")

if result.filter(col("record_key").isNull()).count() != 0:
    raise ValueError("Null record_key found in predictions.")

# Save to a NEW output directory. Existing experiment remains untouched.
model.write().save(str(output_path / "model"))
result.write.parquet(str(output_path / "predictions"))

print("===== RF WITH IDS: VALIDATION =====")
print("Train records:", train_count)
print("Test records:", test_count)
print("Predictions:", prediction_count)
print("Distinct prediction keys:", distinct_keys)
print("Null source keys:", null_keys)
print("Duplicate source keys:", duplicate_keys)
print("Output:", output_path)

for metric in ["accuracy", "weightedPrecision", "weightedRecall", "f1"]:
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName=metric
    )
    print(f"{metric}: {evaluator.evaluate(predictions):.4f}")

print("RF_WITH_IDS: PASS")
spark.stop()
