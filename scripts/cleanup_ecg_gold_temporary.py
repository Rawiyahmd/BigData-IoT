from pyspark.sql import SparkSession
import os

spark = SparkSession.builder.appName("CleanupECGGoldTemporary").getOrCreate()
hconf = spark.sparkContext._jsc.hadoopConfiguration()

hconf.set("fs.s3a.endpoint", "http://100.106.93.85:9000")
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set("fs.s3a.access.key", os.environ["MEDICAL_ECG_ACCESS_KEY"])
hconf.set("fs.s3a.secret.key", os.environ["MEDICAL_ECG_SECRET_KEY"])

path = "s3a://gold/medical_ecg_predictions/_temporary"
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jvm.java.net.URI.create(path), hconf
)
target = spark._jvm.org.apache.hadoop.fs.Path(path)

if fs.exists(target):
    deleted = fs.delete(target, True)
    print("TEMPORARY_DELETE:", deleted)
else:
    print("TEMPORARY_ALREADY_ABSENT")

print("TEMPORARY_EXISTS_AFTER:", fs.exists(target))
spark.stop()
