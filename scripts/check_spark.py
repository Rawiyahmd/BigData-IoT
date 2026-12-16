from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("MediPulseCheck")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

print("SPARK_VERSION:", spark.version)
print("RESULT:", spark.range(1, 101).count())

spark.stop()
