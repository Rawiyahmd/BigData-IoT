import json
from pathlib import Path
from collections import Counter
from kafka import KafkaConsumer, TopicPartition

TOPIC = "medical_sensors_mqtt_test"

source = max(
    Path("generated_data").glob("simulation_*.jsonl"),
    key=lambda p: p.stat().st_mtime
)

with source.open(encoding="utf-8") as f:
    original = [json.loads(line) for line in f if line.strip()]

expected = {r["record_id"]: r for r in original}

consumer = KafkaConsumer(
    bootstrap_servers="100.106.93.85:9092",
    security_protocol="PLAINTEXT",
    enable_auto_commit=False,
    group_id=None,
    consumer_timeout_ms=10000
)

partitions = [
    TopicPartition(TOPIC, i) for i in range(3)
]

consumer.assign(partitions)
consumer.seek_to_beginning(*partitions)

received = []
invalid = 0
total = 0

schema = {
    "record_id": str,
    "patient_id": str,
    "heart_rate": int,
    "pulse_rate": int,
    "respiratory_rate": int,
    "spo2": int,
    "time_seconds": int,
    "event_time": str,
    "source": str
}

try:
    for message in consumer:
        total += 1
        try:
            data = json.loads(message.value.decode("utf-8"))

            if not isinstance(data, dict):
                invalid += 1
                continue

            if data.get("record_id") in expected:
                received.append(data)

                if not all(
                    type(data.get(k)) is t
                    for k, t in schema.items()
                ):
                    invalid += 1

        except (ValueError, UnicodeError):
            invalid += 1
finally:
    consumer.close()

ids = Counter(r["record_id"] for r in received)
duplicates = sum(n - 1 for n in ids.values())
missing = len(set(expected) - set(ids))

modified = sum(
    r != expected[r["record_id"]]
    for r in received
)

print("=" * 55)
print("MEDIPULSE - MQTT TO KAFKA VALIDATION")
print("=" * 55)
print("Topic:", TOPIC)
print("Reference file:", source.name)
print("Partitions:", len(partitions))
print("Total topic messages:", total)
print("Expected records:", len(original))
print("Matching Kafka records:", len(received))
print("Unique records:", len(ids))
print("Missing records:", missing)
print("Duplicate records:", duplicates)
print("Invalid records:", invalid)
print("Modified records:", modified)
print("Distinct patients:", len({
    r.get("patient_id") for r in received
}))
print("=" * 55)

if (len(original) == len(expected) == len(ids) == 20
        and missing == duplicates == invalid == modified == 0):
    print("MQTT TO KAFKA VALIDATION PASSED")
else:
    print("REVIEW REQUIRED")
