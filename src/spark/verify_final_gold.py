from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum
from medical_alerts import configure_s3

spark = SparkSession.builder.appName("FinalGoldValidation").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
configure_s3(spark)

try:
    alerts = spark.read.parquet("s3a://gold/medical_alerts_v2")

    print("=" * 50)
    print("GOLD ALERTS")
    print("Total alerts:", alerts.count())
    print("Unique alert records:", alerts.select("record_id").distinct().count())

    alerts.groupBy("alert_type").count().show(truncate=False)
    alerts.groupBy("patient_id").count().show(truncate=False)

    print("=" * 50)
    print("GOLD STREAMING METRICS")

    metrics = spark.read.parquet(
        "s3a://gold/medical_streaming_metrics_v2"
    )

    print("Total metric windows:", metrics.count())
    print("Distinct patients:", metrics.select("patient_id").distinct().count())

    metrics.agg(
        spark_sum("total_measurements").alias("processed_measurements")
    ).show()

    metrics.orderBy("window_start").show(20, truncate=False)

    assert alerts.count() == 30, "Unexpected alert count"
    assert alerts.select("record_id").distinct().count() == alerts.count()
    assert metrics.count() > 0, "No completed streaming windows"

    print("=" * 50)
    print("ALL FINAL GOLD VALIDATION TESTS PASSED")

finally:
    spark.stop()
