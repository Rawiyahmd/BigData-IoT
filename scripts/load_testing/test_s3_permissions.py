import boto3
import getpass
import uuid

from botocore.config import Config
from botocore.exceptions import ClientError

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="medical-load-test",
    aws_secret_access_key=getpass.getpass("S3 Secret Key: "),
    region_name="us-east-1",
    config=Config(
        signature_version="s3v4",
        connect_timeout=5,
        read_timeout=10,
        retries={"max_attempts": 1},
        s3={"addressing_style": "path"}
    )
)

test_paths = []

for profile in ("1k", "10k"):
    test_paths.extend([
        ("bronze", f"medical_sensor_bronze_load_test_{profile}"),
        ("silver", f"medical_sensor_silver_load_test_{profile}"),
        ("gold", f"medical_alerts_load_test_{profile}"),
        ("gold", f"medical_metrics_load_test_{profile}")
    ])

production_paths = [
    ("bronze", "medical_sensor_bronze"),
    ("silver", "medical_sensor_silver"),
    ("gold", "medical_alerts_v2"),
    ("gold", "medical_streaming_metrics_v2"),
    ("gold", "medical_ml_predictions"),
    ("gold", "medical_ml_evaluation"),
    ("gold", "medical_ml_cluster_stats")
]

failures = 0

print("=" * 60)
print("MEDIPULSE - S3 PERMISSION TEST")
print("=" * 60)

for bucket, prefix in test_paths:
    key = f"{prefix}/permission_test_{uuid.uuid4().hex}.txt"
    payload = b"MediPulse isolated permission test"
    created = False

    try:
        s3.get_bucket_location(Bucket=bucket)

        s3.list_objects_v2(
            Bucket=bucket,
            Prefix=prefix + "/",
            MaxKeys=1
        )

        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload
        )
        created = True

        response = s3.get_object(
            Bucket=bucket,
            Key=key
        )

        assert response["Body"].read() == payload

        s3.delete_object(
            Bucket=bucket,
            Key=key
        )
        created = False

        print(f"PASS: {bucket}/{prefix}")

    except Exception as error:
        failures += 1
        print(f"FAIL: {bucket}/{prefix}: {error}")

    finally:
        if created:
            try:
                s3.delete_object(Bucket=bucket, Key=key)
            except Exception:
                print(f"CLEANUP REQUIRED: {bucket}/{key}")

print("=" * 60)
print("PRODUCTION ACCESS ISOLATION")
print("=" * 60)

for bucket, prefix in production_paths:
    try:
        s3.list_objects_v2(
            Bucket=bucket,
            Prefix=prefix + "/",
            MaxKeys=1
        )

        failures += 1
        print(f"FAIL: Unexpected access to {bucket}/{prefix}")

    except ClientError as error:
        code = error.response["Error"]["Code"]

        if code in ("AccessDenied", "403"):
            print(f"PASS: Access denied to {bucket}/{prefix}")
        else:
            failures += 1
            print(f"FAIL: Unexpected error: {code}")

print("=" * 60)

if failures:
    raise SystemExit(f"PERMISSION TEST FAILED: {failures} errors")

print("ALL S3 PERMISSION TESTS PASSED")
print("=" * 60)
