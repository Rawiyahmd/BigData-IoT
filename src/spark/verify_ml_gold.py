from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from medical_alerts import configure_s3

spark = (
    SparkSession.builder
    .appName("MediPulse-Gold-ML-Validation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3(spark)

    predictions = spark.read.parquet(
        "s3a://gold/medical_ml_predictions"
    )

    evaluation = spark.read.parquet(
        "s3a://gold/medical_ml_evaluation"
    )

    clusters = spark.read.parquet(
        "s3a://gold/medical_ml_cluster_stats"
    )

    print("Total predictions:", predictions.count())

    print("Unique records:",
          predictions.select("record_id").distinct().count())

    print("Total clusters:", clusters.count())

    print("Total outliers:",
          predictions.filter("is_statistical_outlier = true").count())

    print("ML EVALUATION:")
    evaluation.show(truncate=False)

    print("CLUSTER STATISTICS:")
    clusters.show(truncate=False)

    assert predictions.count() == evaluation.first().total_records
    assert predictions.select("record_id").distinct().count() == predictions.count()
    assert clusters.count() == 3
    assert evaluation.count() == 1

    metrics = evaluation.first()

    assert -1 <= metrics.silhouette_score <= 1
    assert metrics.total_records == predictions.count()

    assert predictions.filter(
        "is_statistical_outlier = true"
    ).count() == metrics.outlier_count

    assert clusters.agg(
        F.sum("record_count")
    ).first()[0] == predictions.count()

    assert clusters.agg(
        F.sum("outlier_count")
    ).first()[0] == metrics.outlier_count

    print("ALL GOLD ML VALIDATION TESTS PASSED")

finally:
    spark.stop()

