import argparse
import json
import random
import time
import uuid
import os
from datetime import datetime, timezone
from pathlib import Path


parser = argparse.ArgumentParser(
    description="MediPulse academic data simulator"
)

parser.add_argument("--patients", type=int, default=4)
parser.add_argument("--count", type=int, default=20)
parser.add_argument("--interval", type=float, default=1)
parser.add_argument("--continuous", action="store_true")
parser.add_argument("--send", action="store_true")
parser.add_argument("--alert-every", type=int, default=4)
parser.add_argument(
    "--broker",
    default=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    )
)

args = parser.parse_args()

if args.patients < 1 or args.count < 1:
    parser.error("Patients and count must be positive")

if args.interval < 0 or args.alert_every < 1:
    parser.error("Invalid interval or alert frequency")

if args.continuous and args.interval < 0.1:
    parser.error("Continuous mode requires an interval >= 0.1")

run_id = uuid.uuid4().hex
start_time = time.monotonic()

output_dir = Path("generated_data")
output_dir.mkdir(exist_ok=True)

output_file = output_dir / f"simulation_{run_id}.jsonl"

producer = None

if args.send:
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda value: json.dumps(
            value
        ).encode("utf-8"),
        acks="all"
    )

print("=" * 60)
print("MEDIPULSE - ACADEMIC SIMULATOR")
print("Mode:", "KAFKA LIVE" if args.send else "LOCAL TEST")
print("Patients:", args.patients)
print("Output:", output_file)
print("=" * 60)

count = 0
sent = 0
alerts = 0

try:
    with output_file.open("x", encoding="utf-8") as file:

        while args.continuous or count < args.count:

            patient_number = count % args.patients + 1

            record = {
                "record_id": str(uuid.uuid4()),
                "patient_id": f"SIM_PATIENT_{patient_number:02d}",
                "heart_rate": random.randint(70, 95),
                "pulse_rate": random.randint(70, 95),
                "respiratory_rate": random.randint(15, 22),
                "spo2": random.randint(96, 99),
                "time_seconds": int(
                    time.monotonic() - start_time
                ),
                "event_time": datetime.now(
                    timezone.utc
                ).isoformat(),
                "source": "SYNTHETIC_ACADEMIC_SIMULATION"
            }

            is_alert = (count + 1) % args.alert_every == 0

            if is_alert:
                scenario = alerts % 5

                if scenario == 0:
                    record["heart_rate"] = 135
                elif scenario == 1:
                    record["heart_rate"] = 45
                elif scenario == 2:
                    record["spo2"] = 85
                elif scenario == 3:
                    record["respiratory_rate"] = 35
                else:
                    record["heart_rate"] = 140
                    record["spo2"] = 87

            file.write(json.dumps(record) + "\n")
            file.flush()

            count += 1

            if is_alert:
                alerts += 1

            if producer:
                producer.send(
                    "medical_sensors",
                    value=record
                ).get(timeout=10)

                sent += 1

            status = "SIMULATED ALERT" if is_alert else "NORMAL"

            print(
                f"[{count}] "
                f"{record['patient_id']} | "
                f"HR={record['heart_rate']} | "
                f"SpO2={record['spo2']} | "
                f"RR={record['respiratory_rate']} | "
                f"{status}"
            )

            if args.continuous or count < args.count:
                time.sleep(args.interval)

except KeyboardInterrupt:
    print("\nSimulation stopped by user.")

finally:
    if producer:
        producer.close()

    print("=" * 60)
    print("Generated records:", count)
    print("Kafka acknowledged records:", sent)
    print("Expected simulated alert records:", alerts)
    print("Saved file:", output_file)
    print("=" * 60)

