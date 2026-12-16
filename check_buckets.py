import boto3
import os

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"]
)

print("MINIO BUCKETS:")
for bucket in s3.list_buckets()["Buckets"]:
    print("-", bucket["Name"])
