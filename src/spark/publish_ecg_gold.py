
import os
import sys

from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import col, concat_ws
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


# ============================================================
# 1. CONFIGURATION
# ============================================================

ENDPOINT = "http://100.106.93.85:9000"

INPUT = "/app/data/mllib/ecg_random_forest_weighted_with_ids/predictions"
SOURCE = "/app/datasets/processed/mitbih_features.csv"

PREDICTIONS_PATH = "s3a://gold/medical_ecg_predictions"
EVALUATION_PATH = "s3a://gold/medical_ecg_evaluation"
CONFUSION_PATH = "s3a://gold/medical_ecg_confusion_matrix"

EXPECTED_COUNT = 19398


# ============================================================
# 2. S3A CREDENTIALS
# ============================================================

access_key = os.environ.get("MEDICAL_ECG_ACCESS_KEY")
secret_key = os.environ.get("MEDICAL_ECG_SECRET_KEY")

if not access_key or not secret_key:
    raise RuntimeError("S3A credentials are not configured.")


# ============================================================
# 3. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("MediPulse-ECG-Gold-Publication")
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

spark.sparkContext.setLogLevel("ERROR")


# ============================================================
# 4. HELPER: CHECK IF A GOLD PREFIX CONTAINS REAL FILES
# ============================================================

def prefix_has_files(fs, jvm, destination):
    """
    Returns True only if the prefix contains actual files.
    An existing empty directory/prefix is allowed.
    No deletion or modification is performed.
    """

    path = jvm.org.apache.hadoop.fs.Path(destination)

    if not fs.exists(path):
        return False

    iterator = fs.listFiles(path, True)

    return iterator.hasNext()


# ============================================================
# 5. MAIN PUBLICATION
# ============================================================

try:

    # --------------------------------------------------------
    # A. Load predictions and source metadata
    # --------------------------------------------------------

    print("STEP A: Loading local predictions and source data...")

    predictions = spark.read.parquet(INPUT)

    source = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(SOURCE)
    )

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

    missing = [
        name for name in required
        if name not in predictions.columns
    ]

    if missing:
        raise ValueError(
            f"Missing prediction columns: {missing}"
        )

    if "beat_symbol" not in source.columns:
        raise ValueError(
            "Source dataset is missing beat_symbol."
        )

    print("INPUT_PREDICTIONS: PASS")
    print("SOURCE_DATASET: PASS")


    # --------------------------------------------------------
    # B. Build and validate source composite keys
    # --------------------------------------------------------

    print("STEP B: Validating source composite keys...")

    source = source.withColumn(
        "record_key",
        concat_ws(
            ":",
            col("record_id").cast("string"),
            col("sample_index").cast("string"),
            col("lead")
        )
    )

    invalid_source_keys = (
        source.filter(
            col("record_id").isNull()
            | col("sample_index").isNull()
            | col("lead").isNull()
        ).count()
    )

    duplicate_source_keys = (
        source.groupBy("record_key")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if invalid_source_keys != 0:
        raise ValueError(
            f"Invalid source keys: {invalid_source_keys}"
        )

    if duplicate_source_keys != 0:
        raise ValueError(
            f"Duplicate source keys: {duplicate_source_keys}"
        )

    metadata = source.select(
        "record_key",
        "beat_symbol"
    )

    print("SOURCE_NULL_KEYS:", invalid_source_keys)
    print("SOURCE_DUPLICATE_KEYS:", duplicate_source_keys)
    print("SOURCE_KEY_VALIDATION: PASS")


    # --------------------------------------------------------
    # C. Join beat_symbol to predictions
    # --------------------------------------------------------

    print("STEP C: Joining beat_symbol...")

    predictions = predictions.join(
        metadata,
        on="record_key",
        how="left"
    )

    missing_symbols = (
        predictions.filter(
            col("beat_symbol").isNull()
        ).count()
    )

    if missing_symbols != 0:
        raise ValueError(
            f"Missing beat_symbol values: {missing_symbols}"
        )

    predictions = predictions.select(
        "record_key",
        "record_id",
        "subject_group",
        "sample_index",
        "lead",
        "beat_symbol",
        "label",
        "prediction",
        "probability"
    )

    print("BEAT_SYMBOL_JOIN: PASS")


    # --------------------------------------------------------
    # D. Validate predictions
    # --------------------------------------------------------

    print("STEP D: Validating predictions...")

    total = predictions.count()

    distinct_keys = (
        predictions.select("record_key")
        .distinct()
        .count()
    )

    null_keys = (
        predictions.filter(
            col("record_key").isNull()
        ).count()
    )

    if total != EXPECTED_COUNT:
        raise ValueError(
            f"Unexpected prediction count: {total}"
        )

    if distinct_keys != total:
        raise ValueError(
            "Prediction record_key values are not unique."
        )

    if null_keys != 0:
        raise ValueError(
            f"Null prediction keys: {null_keys}"
        )

    invalid_labels = (
        predictions.filter(
            (~col("label").isin(0.0, 1.0))
            | (~col("prediction").isin(0.0, 1.0))
        ).count()
    )

    if invalid_labels != 0:
        raise ValueError(
            f"Invalid binary labels/predictions: {invalid_labels}"
        )

    print("PREDICTION_ROWS:", total)
    print("DISTINCT_RECORD_KEYS:", distinct_keys)
    print("NULL_RECORD_KEYS:", null_keys)
    print("INVALID_LABELS:", invalid_labels)
    print("PREDICTION_VALIDATION: PASS")


    # --------------------------------------------------------
    # E. Calculate confusion matrix
    # --------------------------------------------------------

    print("STEP E: Calculating evaluation metrics...")

    pairs = (
        predictions.groupBy("label", "prediction")
        .count()
        .collect()
    )

    counts = {
        (int(row["label"]), int(row["prediction"])): row["count"]
        for row in pairs
    }

    tn = counts.get((0, 0), 0)
    fp = counts.get((0, 1), 0)
    fn = counts.get((1, 0), 0)
    tp = counts.get((1, 1), 0)

    def safe_div(a, b):
        return float(a) / b if b else 0.0

    accuracy = safe_div(tp + tn, total)

    abnormal_precision = safe_div(tp, tp + fp)
    abnormal_recall = safe_div(tp, tp + fn)

    abnormal_f1 = safe_div(
        2 * abnormal_precision * abnormal_recall,
        abnormal_precision + abnormal_recall
    )

    normal_precision = safe_div(tn, tn + fn)
    normal_recall = safe_div(tn, tn + fp)

    normal_f1 = safe_div(
        2 * normal_precision * normal_recall,
        normal_precision + normal_recall
    )

    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction"
    )

    weighted_precision = (
        evaluator
        .setMetricName("weightedPrecision")
        .evaluate(predictions)
    )

    weighted_recall = (
        evaluator
        .setMetricName("weightedRecall")
        .evaluate(predictions)
    )

    weighted_f1 = (
        evaluator
        .setMetricName("f1")
        .evaluate(predictions)
    )

    evaluation = spark.createDataFrame([
        Row(
            model_name="Weighted Random Forest",
            accuracy=accuracy,
            precision=weighted_precision,
            recall=weighted_recall,
            f1_score=weighted_f1,
            test_count=total,
            normal_precision=normal_precision,
            normal_recall=normal_recall,
            normal_f1=normal_f1,
            abnormal_precision=abnormal_precision,
            abnormal_recall=abnormal_recall,
            abnormal_f1=abnormal_f1
        )
    ])

    confusion_rows = [
        Row(
            actual_label="normal",
            predicted_label="normal",
            count=tn
        ),
        Row(
            actual_label="normal",
            predicted_label="abnormal",
            count=fp
        ),
        Row(
            actual_label="abnormal",
            predicted_label="normal",
            count=fn
        ),
        Row(
            actual_label="abnormal",
            predicted_label="abnormal",
            count=tp
        )
    ]

    confusion = spark.createDataFrame(confusion_rows)

    print("ACCURACY:", accuracy)
    print("WEIGHTED_PRECISION:", weighted_precision)
    print("WEIGHTED_RECALL:", weighted_recall)
    print("WEIGHTED_F1:", weighted_f1)
    print("CONFUSION_TOTAL:", tn + fp + fn + tp)
    print("METRICS_CALCULATION: PASS")


    # --------------------------------------------------------
    # F. Gold preflight: inspect all destinations
    # --------------------------------------------------------

    print("STEP F: Checking Gold destinations...")

    hadoop_conf = (
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    jvm = spark.sparkContext._jvm

    uri = jvm.java.net.URI("s3a://gold/")

    fs = (
        jvm.org.apache.hadoop.fs.FileSystem.get(
            uri,
            hadoop_conf
        )
    )

    destinations = [
        PREDICTIONS_PATH,
        EVALUATION_PATH,
        CONFUSION_PATH
    ]

    for destination in destinations:

        has_files = prefix_has_files(
            fs,
            jvm,
            destination
        )

        print(
            "DESTINATION:",
            destination,
            "| CONTAINS_FILES:",
            has_files
        )

        if has_files:
            raise FileExistsError(
                "Destination contains existing files. "
                f"Refusing to overwrite: {destination}"
            )

    print("GOLD_PREFLIGHT: PASS")
    print("Existing files found: 0")
    print("No existing data will be overwritten.")


    # --------------------------------------------------------
    # G. Publish Parquet files
    # --------------------------------------------------------

    print("STEP G: Publishing Parquet outputs to Gold...")

    # append is intentional:
    # preflight guarantees that these prefixes contain no files.
    # It also allows Spark to write into an existing empty prefix.

    predictions.write.mode("append").parquet(
        PREDICTIONS_PATH
    )

    print("PREDICTIONS_WRITE: PASS")

    evaluation.write.mode("append").parquet(
        EVALUATION_PATH
    )

    print("EVALUATION_WRITE: PASS")

    confusion.write.mode("append").parquet(
        CONFUSION_PATH
    )

    print("CONFUSION_WRITE: PASS")


    # --------------------------------------------------------
    # H. Read back and verify Gold outputs
    # --------------------------------------------------------

    print("STEP H: Reading published Gold data...")

    saved_predictions = spark.read.parquet(
        PREDICTIONS_PATH
    )

    saved_evaluation = spark.read.parquet(
        EVALUATION_PATH
    )

    saved_confusion = spark.read.parquet(
        CONFUSION_PATH
    )

    saved_count = saved_predictions.count()

    saved_distinct = (
        saved_predictions.select("record_key")
        .distinct()
        .count()
    )

    saved_nulls = (
        saved_predictions.filter(
            col("record_key").isNull()
        ).count()
    )

    saved_eval_count = saved_evaluation.count()

    saved_confusion_total = (
        saved_confusion
        .agg({"count": "sum"})
        .first()[0]
    )

    if (
        saved_count != EXPECTED_COUNT
        or saved_distinct != EXPECTED_COUNT
        or saved_nulls != 0
        or saved_eval_count != 1
        or saved_confusion_total != EXPECTED_COUNT
    ):
        raise ValueError(
            "Gold read-back verification failed."
        )

    print("===== GOLD READ-BACK VERIFICATION =====")

    print("Predictions:", saved_count)
    print("Distinct record_key:", saved_distinct)
    print("Null record_key:", saved_nulls)
    print("Evaluation rows:", saved_eval_count)
    print("Confusion total:", saved_confusion_total)

    print("\n===== EVALUATION =====")
    saved_evaluation.show(truncate=False)

    print("\n===== CONFUSION MATRIX =====")
    saved_confusion.orderBy(
        "actual_label",
        "predicted_label"
    ).show(truncate=False)

    print("GOLD_READ_BACK: PASS")
    print("ECG_GOLD_PUBLICATION: PASS")


except Exception as exc:

    print("ECG_GOLD_PUBLICATION: FAIL")
    print("ERROR TYPE:", type(exc).__name__)
    print("ERROR:", str(exc)[:1500])

    sys.exit(1)


finally:

    spark.stop()
