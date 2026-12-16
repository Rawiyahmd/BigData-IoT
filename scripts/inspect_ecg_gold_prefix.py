from pyspark.sql import SparkSession
import os

spark = (
    SparkSession.builder
    .appName("InspectECGGoldPrefix")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", "http://100.106.93.85:9000")
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set("fs.s3a.access.key", os.environ["MEDICAL_ECG_ACCESS_KEY"])
hconf.set("fs.s3a.secret.key", os.environ["MEDICAL_ECG_SECRET_KEY"])
hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

path = "s3a://gold/medical_ecg_predictions"
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jvm.java.net.URI.create(path), hconf
)
root = spark._jvm.org.apache.hadoop.fs.Path(path)

file_count = 0
total_bytes = 0

def inspect(p):
    global file_count, total_bytes
    for item in fs.listStatus(p):
        if item.isDirectory():
            print("DIRECTORY:", item.getPath().toString())
            inspect(item.getPath())
        else:
            file_count += 1
            total_bytes += item.getLen()
            print(
                "FILE:", item.getPath().toString(),
                "| SIZE:", item.getLen()
            )

print("=== GOLD PREDICTIONS PREFIX ===")
if fs.exists(root):
    inspect(root)
    print("TOTAL_FILES:", file_count)
    print("TOTAL_BYTES:", total_bytes)
else:
    print("PREDICTIONS_PREFIX_NOT_FOUND")

spark.stop()
