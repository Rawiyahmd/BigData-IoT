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

def get_partitions(bucket, table):
    prefix = table + "/"
    partitions = set()
    metadata = False

    paginator = client.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
        Delimiter="/"
    ):
        for item in page.get("CommonPrefixes", []):
            folder = item["Prefix"][len(prefix):].rstrip("/")

            if folder.startswith("patient_id="):
                partitions.add(folder)

            if folder == ".hoodie":
                metadata = True

    print("\n", bucket.upper())
    print("Hudi metadata:", metadata)
    print("Total patient partitions:", len(partitions))

    for partition in sorted(partitions):
        print(" -", partition)

    assert metadata, "Hudi metadata missing"
    assert partitions, "No patient partitions found"

    return partitions

bronze = get_partitions("bronze", "medical_sensor_bronze")
silver = get_partitions("silver", "medical_sensor_silver")

missing = bronze - silver
extra = silver - bronze

print("\n=== PARTITION COMPARISON ===")
print("Bronze partitions:", len(bronze))
print("Silver partitions:", len(silver))
print("Missing in Silver:", sorted(missing))
print("Extra in Silver:", sorted(extra))

if not missing and not extra:
    print("PARTITION VALIDATION PASSED")
else:
    print("PARTITION DIFFERENCES DETECTED")
    raise SystemExit(1)
