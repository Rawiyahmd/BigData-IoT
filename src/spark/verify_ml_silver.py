from pyspark.sql import SparkSession
from medical_alerts import configure_s3

spark = (
    SparkSession.builder
    .appName("MediPulse-Silver-ML-Validation")
    .config("spark.serializer",
            "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3(spark)

    df = spark.read.format("hudi").load(
        "s3a://silver/medical_sensor_silver"
    )

    print("SILVER READ SUCCESS")
    print("Total records:", df.count())

    df.select(
        "record_id",
        "patient_id",
        "heart_rate",
        "pulse_rate",
        "respiratory_rate",
        "spo2"
    ).show(5, truncate=False)

    print("Feature statistics:")

    df.select(
        "heart_rate",
        "pulse_rate",
        "respiratory_rate",
        "spo2"
    ).describe().show()

    print("SILVER ML VALIDATION PASSED")

finally:
    spark.stop()
