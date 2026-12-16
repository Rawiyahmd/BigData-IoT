import os
import sys
from pyspark.sql import SparkSession

endpoint = "http://100.106.93.85:9000"
access_key = os.environ.get("MEDICAL_ECG_ACCESS_KEY")
secret_key = os.environ.get("MEDICAL_ECG_SECRET_KEY")

if not access_key or not secret_key:
    print("ERROR: S3A credentials are not configured.")
    sys.exit(1)

spark = (
    SparkSession.builder
    .appName("MediPulse_ECG_Gold_S3A_ReadOnly_Test")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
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

paths = [
    "s3a://gold/medical_ecg_predictions",
    "s3a://gold/medical_ecg_evaluation",
    "s3a://gold/medical_ecg_confusion_matrix",
]

try:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    s3a_uri = spark.sparkContext._jvm.java.net.URI("s3a://gold/")
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
        s3a_uri,
        hadoop_conf
    )

    print("S3A_AUTHENTICATION: PASS")

    for path in paths:
        target = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path)
        try:
            exists = fs.exists(target)
            print(f"PATH: {path} | EXISTS: {exists}")

            if exists:
                status = fs.getFileStatus(target)
                print(f"  TYPE: {'DIRECTORY' if status.isDirectory() else 'FILE'}")
                if status.isDirectory():
                    for item in fs.listStatus(target):
                        print(f"  ITEM: {item.getPath().getName()}")
        except Exception as exc:
            print(f"PATH_CHECK_ERROR: {path} | {type(exc).__name__}: {exc}")
            raise

    print("S3A_READ_ONLY_TEST: PASS")

except Exception as exc:
    print("S3A_READ_ONLY_TEST: FAIL")
    print("ERROR TYPE:", type(exc).__name__)
    print("ERROR:", str(exc)[:1200])
    sys.exit(2)

finally:
    spark.stop()
