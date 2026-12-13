import json
import time
import subprocess
import sys
from pathlib import Path
import paho.mqtt.client as mqtt

TOPIC = "medipulse/constantes"

result = subprocess.run(
    [sys.executable, "simulator/live_simulator.py",
     "--patients", "5", "--count", "20", "--interval", "0"],
    capture_output=True, text=True, check=True
)

filename = next(
    line.split("Saved file:", 1)[1].strip()
    for line in result.stdout.splitlines()
    if line.startswith("Saved file:")
)

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect("localhost", 1883)
client.loop_start()

print("MEDIPULSE - MQTT PUBLISHER")
print("Topic:", TOPIC)

sent = 0

try:
    with Path(filename).open(encoding="utf-8") as file:
        for line in file:
            record = json.loads(line)
            info = client.publish(TOPIC, json.dumps(record), qos=1)
            info.wait_for_publish(timeout=10)

            if not info.is_published():
                raise TimeoutError("MQTT acknowledgement failed")

            sent += 1
            print(f"[{sent}] {record['patient_id']} | HR={record['heart_rate']} | SpO2={record['spo2']} | ACK OK")
            time.sleep(1)
finally:
    client.disconnect()
    client.loop_stop()

print("MQTT acknowledged messages:", sent)
