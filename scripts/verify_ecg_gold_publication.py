import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

ENDPOINT = "http://100.106.93.85:9000"

PREDICTIONS_PATH = "s3a://gold/medical_ecg_predictions"
EVALUATION_PATH = "s3a://gold/medical_ecg_evaluation"
CONFUSION_PATH = "s3a://gold/medical_ecg_confusion_matrix"

EXPECTED_COUNT = 19398
TOLERANCE = 0.000001


def check(condition, message):
    if not condition:
        raise AssertionError(message)

    print(f"[PASS] {message}")


# ============================================================
# CREDENTIALS
# ============================================================

access_key = os.getenv("MEDICAL_ECG_ACCESS_KEY")
secret_key = os.getenv("MEDICAL_ECG_SECRET_KEY")

if not access_key or not secret_key:
    raise RuntimeError(
        "S3A credentials are missing from environment variables."
    )


# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("VerifyECGGoldPublication")
    .config("spark.hadoop.fs.s3a.endpoint", ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", access_key)
    .config("spark.hadoop.fs.s3a.secret.key", secret_key)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # ========================================================
    # 1. VERIFY GOLD PREDICTIONS
    # ========================================================

    print("\n=== 1. VERIFY GOLD PREDICTIONS ===")

    predictions = spark.read.parquet(PREDICTIONS_PATH)

    required_prediction_columns = {
        "record_key",
        "record_id",
        "subject_group",
        "sample_index",
        "lead",
        "beat_symbol",
        "label",
        "prediction",
        "probability"
    }

    check(
        required_prediction_columns.issubset(set(predictions.columns)),
        "Predictions schema contains all required columns"
    )

    prediction_count = predictions.count()

    distinct_keys = (
        predictions
        .select("record_key")
        .distinct()
        .count()
    )

    null_keys = (
        predictions
        .filter(F.col("record_key").isNull())
        .count()
    )

    duplicate_keys = prediction_count - distinct_keys

    print("PREDICTION_ROWS:", prediction_count)
    print("DISTINCT_RECORD_KEYS:", distinct_keys)
    print("NULL_RECORD_KEYS:", null_keys)
    print("DUPLICATE_RECORD_KEYS:", duplicate_keys)

    check(
        prediction_count == EXPECTED_COUNT,
        "Predictions row count is 19398"
    )

    check(
        distinct_keys == EXPECTED_COUNT,
        "All record_key values are unique"
    )

    check(
        null_keys == 0,
        "No null record_key values"
    )

    check(
        duplicate_keys == 0,
        "No duplicate record_key values"
    )


    # ========================================================
    # 2. VERIFY GOLD EVALUATION
    # ========================================================

    print("\n=== 2. VERIFY GOLD EVALUATION ===")

    evaluation = spark.read.parquet(EVALUATION_PATH)

    required_evaluation_columns = {
        "model_name",
        "accuracy",
        "precision",
        "recall",
        "f1_score",
        "test_count",
        "normal_precision",
        "normal_recall",
        "normal_f1",
        "abnormal_precision",
        "abnormal_recall",
        "abnormal_f1"
    }

    check(
        required_evaluation_columns.issubset(set(evaluation.columns)),
        "Evaluation schema contains all required metrics"
    )

    evaluation_count = evaluation.count()

    check(
        evaluation_count == 1,
        "Evaluation contains exactly one row"
    )

    metrics = evaluation.first().asDict()

    print("EVALUATION_ROW:", metrics)

    check(
        metrics["model_name"] == "Weighted Random Forest",
        "Model name is Weighted Random Forest"
    )

    check(
        int(metrics["test_count"]) == EXPECTED_COUNT,
        "Evaluation test_count is 19398"
    )

    expected_metrics = {
        "accuracy": 0.6889370038148263,
        "precision": 0.6608229673635186,
        "recall": 0.6889370038148263,
        "f1_score": 0.6714719350390816
    }

    for name, expected in expected_metrics.items():

        actual = float(metrics[name])

        check(
            abs(actual - expected) <= TOLERANCE,
            f"{name} matches published model metric"
        )


    # ========================================================
    # 3. VERIFY GOLD CONFUSION MATRIX
    # ========================================================

    print("\n=== 3. VERIFY GOLD CONFUSION MATRIX ===")

    confusion = spark.read.parquet(CONFUSION_PATH)

    required_confusion_columns = {
        "actual_label",
        "predicted_label",
        "count"
    }

    check(
        required_confusion_columns.issubset(set(confusion.columns)),
        "Confusion matrix schema is valid"
    )

    confusion_count = confusion.count()

    confusion_total = (
        confusion
        .agg(F.sum("count"))
        .first()[0]
    )

    print("CONFUSION_ROWS:", confusion_count)
    print("CONFUSION_TOTAL:", confusion_total)

    confusion.orderBy(
        "actual_label",
        "predicted_label"
    ).show(truncate=False)

    check(
        confusion_count == 4,
        "Confusion matrix contains four cells"
    )

    check(
        int(confusion_total) == EXPECTED_COUNT,
        "Confusion total is 19398"
    )

    # Labels are strings in the published Parquet data.
    actual_cells = {
        (
            str(row["actual_label"]),
            str(row["predicted_label"])
        ): int(row["count"])
        for row in confusion.collect()
    }

    expected_cells = {
        ("normal", "normal"): 11986,
        ("normal", "abnormal"): 2319,
        ("abnormal", "normal"): 3715,
        ("abnormal", "abnormal"): 1378
    }

    check(
        actual_cells == expected_cells,
        "All four confusion matrix counts match"
    )


    # ========================================================
    # FINAL RESULT
    # ========================================================

    print("\n===================================")
    print("ECG_GOLD_VERIFICATION: PASS")
    print("Predictions: VERIFIED")
    print("Evaluation: VERIFIED")
    print("Confusion Matrix: VERIFIED")
    print("READ ONLY: No data was written or deleted.")
    print("===================================")


except Exception as error:

    print("\nECG_GOLD_VERIFICATION: FAIL")
    print("ERROR:", str(error))

    sys.exit(1)


finally:

    spark.stop()
