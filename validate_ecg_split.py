from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("MediPulseECGSplitValidation")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

data_path = "/app/datasets/processed/mitbih_features.csv"
split_path = "/app/datasets/processed/medipulse_subject_split.csv"

try:
    ecg = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(data_path)
    )

    manifest = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(split_path)
    )

    required_ecg = {"subject_group", "beat_symbol"}
    required_manifest = {"subject_group", "split"}

    assert required_ecg.issubset(set(ecg.columns)), (
        "Missing required ECG columns"
    )
    assert required_manifest.issubset(set(manifest.columns)), (
        "Missing required manifest columns"
    )

    # Basic counts
    ecg_rows = ecg.count()
    manifest_rows = manifest.count()

    # Manifest validation
    duplicate_subjects = (
        manifest.groupBy("subject_group")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    null_subjects = manifest.filter(
        col("subject_group").isNull()
    ).count()

    invalid_splits = manifest.filter(
        ~col("split").isin("train", "test")
        | col("split").isNull()
    ).count()

    train_subjects = manifest.filter(
        col("split") == "train"
    ).select("subject_group").distinct().count()

    test_subjects = manifest.filter(
        col("split") == "test"
    ).select("subject_group").distinct().count()

    overlap = (
        manifest.filter(col("split") == "train")
        .select("subject_group")
        .intersect(
            manifest.filter(col("split") == "test")
            .select("subject_group")
        )
        .count()
    )

    # Coverage validation
    ecg_subjects = ecg.select("subject_group").distinct()
    manifest_subjects = manifest.select("subject_group").distinct()

    unmatched_ecg = ecg_subjects.join(
        manifest_subjects, on="subject_group", how="left_anti"
    ).count()

    extra_manifest = manifest_subjects.join(
        ecg_subjects, on="subject_group", how="left_anti"
    ).count()

    # Join validation
    joined = ecg.join(manifest, on="subject_group", how="left")
    unmatched_records = joined.filter(
        col("split").isNull()
    ).count()

    checks = {
        "ECG records exist": ecg_rows > 0,
        "Manifest has 47 subjects": manifest_rows == 47,
        "38 train subjects": train_subjects == 38,
        "9 test subjects": test_subjects == 9,
        "No duplicate manifest subjects": duplicate_subjects == 0,
        "No null subject IDs": null_subjects == 0,
        "No invalid split labels": invalid_splits == 0,
        "No train/test subject overlap": overlap == 0,
        "All ECG subjects in manifest": unmatched_ecg == 0,
        "No extra manifest subjects": extra_manifest == 0,
        "No unmatched ECG records": unmatched_records == 0,
    }

    print("\n===== MEDIPULSE ECG SPLIT VALIDATION =====")
    print(f"ECG records: {ecg_rows}")
    print(f"Manifest subjects: {manifest_rows}")
    print(f"Train subjects: {train_subjects}")
    print(f"Test subjects: {test_subjects}")
    print(f"Duplicate subjects: {duplicate_subjects}")
    print(f"Invalid split labels: {invalid_splits}")
    print(f"Train/Test overlap: {overlap}")
    print(f"Unmatched ECG subjects: {unmatched_ecg}")
    print(f"Extra manifest subjects: {extra_manifest}")
    print(f"Unmatched ECG records: {unmatched_records}")

    print("\n===== CHECK RESULTS =====")
    for name, passed in checks.items():
        print(f"{'PASS' if passed else 'FAIL'}: {name}")

    if not all(checks.values()):
        raise RuntimeError("ECG split validation FAILED")

    print("\nFINAL RESULT: PASS")

finally:
    spark.stop()
