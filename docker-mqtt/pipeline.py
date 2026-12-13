"""MediPulse isolated demonstration. No connection until main() runs."""
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

CHANNEL = "medipulse/docker-demo/constantes"
READY = Path("/tmp/ready")
FIELDS = dict(record_id=str, patient_id=str, heart_rate=int, pulse_rate=int,
              respiratory_rate=int, spo2=int, time_seconds=int, event_time=str, source=str)


def measure(i, elapsed):
    return dict(record_id=str(uuid.uuid4()), patient_id=f"SIM_PATIENT_{i % 5 + 1:02d}",
                heart_rate=135 if i % 4 == 3 else random.randint(70, 95),
                pulse_rate=random.randint(70, 95), respiratory_rate=random.randint(15, 22),
                spo2=random.randint(96, 99), time_seconds=int(elapsed),
                event_time=datetime.now(timezone.utc).isoformat(),
                source="SYNTHETIC_ACADEMIC_SIMULATION")


def decode(data):
    r = json.loads(data)
    if not isinstance(r, dict) or r.keys() != FIELDS.keys() or any(
            type(r[k]) is not t for k, t in FIELDS.items()):
        raise ValueError("Invalid schema")
    uuid.UUID(r["record_id"])
    if not r["patient_id"] or not r["source"] or datetime.fromisoformat(r["event_time"]).tzinfo is None:
        raise ValueError("Missing metadata")
    return r


def target(env):
    if env.get("FORWARD", "no") == "no":
        return None
    if env.get("FORWARD") != "yes" or env.get("KAFKA_TOPIC") != "medipulse_docker_demo":
        raise ValueError("Only the dedicated Docker demo topic is permitted")
    return env["KAFKA_BOOTSTRAP_SERVERS"], env["KAFKA_TOPIC"]


def main(role):
    import paho.mqtt.client as mqtt
    host = os.environ["MQTT_HOST"]
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if role == "publish":
        client.connect(host, 1883)
        client.loop_start()
        try:
            start = time.monotonic()
            for i in range(20):
                row = measure(i, time.monotonic() - start)
                info = client.publish(CHANNEL, json.dumps(row), qos=1)
                info.wait_for_publish(timeout=10)
                if not info.is_published():
                    raise TimeoutError("No MQTT ACK")
                print("MQTT ACK", i+1, row["record_id"])
                time.sleep(1)
        finally:
            client.disconnect()
            client.loop_stop()
        return

    READY.unlink(missing_ok=True)
    config = target(os.environ)
    producer = None
    if config:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=config[0], acks="all",
                                 max_block_ms=10000, request_timeout_ms=30000)
    seen, patients = set(), set()

    def connected(c, userdata, flags, reason, props):
        if reason.is_failure:
            raise ConnectionError(str(reason))
        c.subscribe(CHANNEL, qos=1)

    def subscribed(c, userdata, mid, reasons, props):
        if not reasons or any(r.is_failure for r in reasons):
            raise ConnectionError("Subscription refused")
        READY.touch()
        print("SUBSCRIBED", CHANNEL, "Kafka enabled:", bool(config))

    def receive(c, userdata, msg):
        row = decode(msg.payload)
        key = row["record_id"]
        if key in seen:
            print("DUPLICATE", key)
            return
        if producer is not None:
            producer.send(config[1], key=row["patient_id"].encode(), value=msg.payload).get(timeout=15)
        seen.add(key)
        patients.add(row["patient_id"])
        print("KAFKA ACK" if config else "DRY RUN OK", len(seen), key)
        if len(seen) == 20:
            print("Unique records:", len(seen), "Patients:", len(patients))

    client.on_connect = connected
    client.on_subscribe = subscribed
    client.on_disconnect = lambda *args: READY.unlink(missing_ok=True)
    client.on_message = receive
    try:
        client.connect(host, 1883)
        client.loop_forever()
    finally:
        READY.unlink(missing_ok=True)
        client.disconnect()
        if producer is not None:
            producer.close(timeout=5)


if __name__ == "__main__":
    if sys.argv[1:] not in (["bridge"], ["publish"]):
        raise SystemExit("Choose bridge or publish")
    main(sys.argv[1])
