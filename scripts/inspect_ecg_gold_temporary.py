from pyspark.sql import SparkSession
import os

spark = SparkSession.builder.appName("InspectECGGoldTemporary").getOrCreate()
hconf = spark.sparkContext._jsc.hadoopConfiguration()

hconf.set("fs.s3a.endpoint", "http://100.106.93.85:9000")
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set("fs.s3a.access.key", os.environ["MEDICAL_ECG_ACCESS_KEY"])
hconf.set("fs.s3a.secret.key", os.environ["MEDICAL_ECG_SECRET_KEY"])
hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

path = "s3a://gold/medical_ecg_predictions/_temporary"
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jvm.java.net.URI.create(path), hconf
)
root = spark._jvm.org.apache.hadoop.fs.Path(path)

def inspect(p):
    for item in fs.listStatus(p):
        print("DIRECTORY:" if item.isDirectory() else "FILE:",
              item.getPath().toString(),
              "SIZE:", item.getLen())
        if item.isDirectory():
            inspect(item.getPath())

print("=== TEMPORARY CONTENTS ===")
if fs.exists(root):
    inspect(root)
else:
    print("TEMPORARY_PATH_NOT_FOUND")

spark.stop()
