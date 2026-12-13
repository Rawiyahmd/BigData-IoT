import boto3
from getpass import getpass
from botocore.config import Config

client = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=input("S3 username: "),
    aws_secret_access_key=getpass("S3 password: "),
    config=Config(
        signature_version="s3v4",
        connect_timeout=5,
        read_timeout=15,
        retries={"max_attempts": 1},
        s3={"addressing_style": "path"}
    )
)

expected = {
    "hoodie.table.type": "COPY_ON_WRITE",
    "hoodie.table.recordkey.fields": "record_id",
    "hoodie.table.partition.fields": "patient_id",
    "hoodie.table.ordering.fields": "time_seconds",
    "hoodie.table.base.file.format": "PARQUET",
    "hoodie.datasource.write.hive_style_partitioning": "true",
    "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
    "hoodie.table.version": "9"
}

failures = 0

for bucket in ["bronze", "silver"]:
    table = f"medical_sensor_{bucket}"

    response = client.get_object(
        Bucket=bucket,
        Key=f"{table}/.hoodie/hoodie.properties"
    )

    content = response["Body"].read().decode("utf-8")

    properties = {}

    for line in content.splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            properties[key.strip()] = value.strip()

    print(f"\n=== {bucket.upper()} METADATA ===")

    checks = {
        **expected,
        "hoodie.table.name": table
    }

    for key, value in checks.items():
        actual = properties.get(key)
        passed = actual == value

        print(f"[{'PASS' if passed else 'FAIL'}] {key}: {actual}")

        if not passed:
            failures += 1

print("\n=== FINAL RESULT ===")
print("Failed checks:", failures)

if failures == 0:
    print("ALL HUDI METADATA VALIDATIONS PASSED")
else:
    raise SystemExit(1)
