import json
import importlib
import os

DRY_RUN = True
TOPIC = "iot_sensors"

if not DRY_RUN:
    try:
        KafkaProducer = importlib.import_module("kafka").KafkaProducer
    except ImportError as exc:
        raise ImportError(
            "Kafka support is missing. Install it with: "
            "python -m pip install kafka-python"
        ) from exc

    producer = KafkaProducer(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ),
        value_serializer=lambda data: json.dumps(data).encode("utf-8")
    )

count = 0

with open("sensor_data.jsonl", "r") as file:
    for line in file:
        data = json.loads(line)

        if DRY_RUN:
            print("Ready to send:", data["sensor_id"])
        else:
            producer.send(TOPIC, value=data).get(timeout=10)

        count += 1

if not DRY_RUN:
    producer.close()

print("Records processed:", count)