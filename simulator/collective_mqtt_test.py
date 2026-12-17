import json
import time
from pathlib import Path
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

def main():
    path = Path("generated_data/collective_e8fe8d3498/records.jsonl")

    records = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
    ]

    assert len(records) == 60
    assert len({r["record_id"] for r in records}) == 60

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect("localhost", 1883)
    client.loop_start()

    sent = 0

    print("=" * 55)
    print("MEDIPULSE - LOCAL MQTT TEST")
    print("Total records:", len(records))
    print("=" * 55)

    try:
        for record in records:

            record["event_time"] = datetime.now(
                timezone.utc
            ).isoformat()

            info = client.publish(
                "medipulse/constantes",
                json.dumps(record),
                qos=1
            )

            info.wait_for_publish(timeout=10)

            if not info.is_published():
                raise RuntimeError("MQTT acknowledgement missing")

            sent += 1

            print(
                f"[{sent}/60] "
                f"{record['patient_id']} | "
                f"HR={record['heart_rate']} | ACK OK"
            )

            time.sleep(0.5)

    finally:
        client.disconnect()
        client.loop_stop()

    print("=" * 55)
    print("MQTT acknowledged:", sent)
    print("=" * 55)


if __name__ == "__main__":
    main()
