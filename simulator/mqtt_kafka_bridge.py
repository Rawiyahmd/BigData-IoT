import json
import argparse
import paho.mqtt.client as mqtt

parser = argparse.ArgumentParser()
parser.add_argument("--send", action="store_true")
parser.add_argument("--broker", default="localhost:9092")
parser.add_argument("--topic", default="constantes")
args = parser.parse_args()

producer = None
received = 0
forwarded = 0

if args.send:
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all"
    )

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code != 0:
        print("Connection failed:", reason_code)
        return
    print("MQTT CONNECTED")
    client.subscribe("medipulse/constantes", qos=1)
    print("Waiting for patient data...")

def on_message(client, userdata, msg):
    global received, forwarded

    try:
        data = json.loads(msg.payload.decode("utf-8"))

        required = [
            "record_id", "patient_id", "heart_rate",
            "spo2", "respiratory_rate", "event_time"
        ]

        if not isinstance(data, dict) or not all(
            data.get(field) is not None for field in required
        ):
            print("Invalid record")
            return

        received += 1

        if producer:
            producer.send(
                args.topic,
                key=data["patient_id"].encode("utf-8"),
                value=data
            ).get(timeout=10)
            forwarded += 1
            status = "KAFKA ACK"
        else:
            status = "DRY RUN OK"

        print(
            f"[{received}] {data['patient_id']} | "
            f"HR={data['heart_rate']} | "
            f"SpO2={data['spo2']} | {status}"
        )

    except Exception as error:
        print("ERROR:", error)

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

print("MEDIPULSE - MQTT TO KAFKA BRIDGE")
print("Mode:", "LIVE" if args.send else "DRY RUN")
print("Kafka target:", args.topic)

try:
    client.connect("localhost", 1883)
    client.loop_forever()
except KeyboardInterrupt:
    print("Bridge stopped")
finally:
    client.disconnect()
    if producer:
        producer.close()
    print("Valid records received:", received)
    print("Kafka acknowledged:", forwarded)
