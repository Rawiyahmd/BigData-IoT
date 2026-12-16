import json
from minio import Minio
from urllib.parse import urlparse

with open("credentials.json", "r") as f:
    config = json.load(f)

endpoint = urlparse(config["url"]).netloc

client = Minio(
    endpoint,
    access_key=config["accessKey"],
    secret_key=config["secretKey"],
    secure=False
)

try:
    objects = client.list_objects(
        "silver",
        prefix="medical_sensor_silver/",
        recursive=False
    )

    print("MinIO authentication: SUCCESS")
    print("Silver table objects:")

    for obj in objects:
        print(obj.object_name)

except Exception as e:
    print("Connection failed:", type(e).__name__, str(e))