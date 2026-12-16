from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# 1. Spark Session
spark = (
    SparkSession.builder
    .appName("MediPulse-ECG-RandomForest-Weighted")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Input datasets
data_path = "/app/datasets/processed/mitbih_features.csv"
split_path = "/app/datasets/processed/medipulse_subject_split.csv"

ecg = spark.read.option("header", True).option("inferSchema", True).csv(data_path)
manifest = spark.read.option("header", True).csv(split_path)

# 3. Join and create labels
df = ecg.join(manifest, on="subject_group", how="inner")

normal = ["N"]
abnormal = ["L", "R", "V", "A", "F", "j", "a", "E", "J", "e", "S"]

df = df.filter(col("beat_symbol").isin(normal + abnormal))

df = df.withColumn(
    "label",
    when(col("beat_symbol").isin(normal), 0.0).otherwise(1.0)
)

# 4. ECG features
features = [
    "rr_interval",
    "mean_amplitude",
    "std_amplitude",
    "max_amplitude",
    "min_amplitude",
    "peak_to_peak",
    "energy"
]

# 5. Build feature vector
assembler = VectorAssembler(
    inputCols=features,
    outputCol="features",
    handleInvalid="error"
)

data = assembler.transform(df).select(
    "subject_group", "split", "label", "features"
)

# 6. Preserve the existing subject-level split
train = data.filter(col("split") == "train")
test = data.filter(col("split") == "test")

print("===== DATASET SIZES =====")
train_count = train.count()
test_count = test.count()

print("Train:", train_count)
print("Test:", test_count)

# 7. Calculate class weights using TRAIN only
print("===== TRAIN CLASS DISTRIBUTION =====")

class_counts = {
    row["label"]: row["count"]
    for row in train.groupBy("label").count().collect()
}

normal_count = class_counts.get(0.0, 0)
abnormal_count = class_counts.get(1.0, 0)

if normal_count == 0 or abnormal_count == 0:
    raise ValueError("Both classes must be present in the training dataset.")

total_train = normal_count + abnormal_count

normal_weight = total_train / (2.0 * normal_count)
abnormal_weight = total_train / (2.0 * abnormal_count)

print("Normal count:", normal_count)
print("Abnormal count:", abnormal_count)
print("Normal weight:", normal_weight)
print("Abnormal weight:", abnormal_weight)

train = train.withColumn(
    "class_weight",
    when(col("label") == 0.0, lit(normal_weight))
    .otherwise(lit(abnormal_weight))
)

# 8. Random Forest with class weights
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

# 9. Test predictions
predictions = model.transform(test)

print("===== SAMPLE PREDICTIONS =====")
predictions.select(
    "subject_group", "label", "prediction", "probability"
).show(10, truncate=False)

# 10. Evaluation
print("===== EVALUATION METRICS =====")

for metric in ["accuracy", "weightedPrecision", "weightedRecall", "f1"]:
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName=metric
    )
    print(f"{metric}: {evaluator.evaluate(predictions):.4f}")

# 11. Abnormal class metrics
print("===== ABNORMAL CLASS METRICS =====")

for metric in ["precisionByLabel", "recallByLabel", "fMeasureByLabel"]:
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName=metric,
        metricLabel=1.0
    )
    print(f"Abnormal {metric}: {evaluator.evaluate(predictions):.4f}")

# 12. Confusion matrix
print("===== CONFUSION MATRIX =====")
predictions.groupBy("label", "prediction").count().orderBy(
    "label", "prediction"
).show()

# 13. Save weighted experiment separately
output_path = "/app/data/mllib/ecg_random_forest_weighted"

model.write().overwrite().save(output_path + "/model")

predictions.select(
    "subject_group", "label", "prediction", "probability"
).write.mode("overwrite").parquet(output_path + "/predictions")

print("Weighted Random Forest training and evaluation completed.")

spark.stop()
