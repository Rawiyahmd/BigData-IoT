import argparse
import json
import random
import time
import uuid
import os
from datetime import datetime, timezone
from pathlib import Path

parser = argparse.ArgumentParser(
    description="MediPulse Big Data Load Simulator"
)

parser.add_argument("--patients", type=int, default=50)
parser.add_argument("--count", type=int, default=10000)
parser.add_argument("--interval", type=float, default=0)
parser.add_argument("--alert-every", type=int, default=17)
parser.add_argument("--batch-size", type=int, default=500)
parser.add_argument("--report-every", type=int, default=1000)
parser.add_argument("--send", action="store_true")

parser.add_argument(
    "--broker",
    default=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    )
)

parser.add_argument(
    "--topic",
    default="medical_sensors_load_test"
)

args = parser.parse_args()

if min(
    args.patients,
    args.count,
    args.alert_every,
    args.batch_size,
    args.report_every
) < 1 or args.interval < 0:
    parser.error("Invalid simulation parameters")

if args.send and not args.topic.startswith(
    "medical_sensors_load_test"
):
    parser.error("Only isolated load-test topics are allowed")

run_id = uuid.uuid4().hex
output_dir = Path("generated_data")
output_dir.mkdir(exist_ok=True)

output_file = output_dir / f"load_test_{run_id}.jsonl"

producer = None
pending = []
generated = 0
acknowledged = 0
alerts = 0

if args.send:
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda value: json.dumps(
            value
        ).encode("utf-8"),
        acks="all",
        linger_ms=20,
        batch_size=32768,
        buffer_memory=8388608
    )

print("=" * 60)
print("MEDIPULSE - BIG DATA LOAD SIMULATOR")
print("Patients:", args.patients)
print("Target records:", args.count)
print("Mode:", "KAFKA" if args.send else "LOCAL TEST")
print("Topic:", args.topic)
print("=" * 60)

start = time.perf_counter()

try:
    with output_file.open("x", encoding="utf-8") as file:

        for i in range(args.count):

            patient_number = i % args.patients + 1

            record = {
                "record_id": str(uuid.uuid4()),
                "patient_id": f"LOAD_PATIENT_{patient_number:04d}",
                "heart_rate": random.randint(70, 95),
                "pulse_rate": random.randint(70, 95),
                "respiratory_rate": random.randint(15, 22),
                "spo2": random.randint(96, 99),
                "time_seconds": int(time.perf_counter() - start),
                "event_time": datetime.now(
                    timezone.utc
                ).isoformat(),
                "source": "SYNTHETIC_LOAD_TEST"
            }

            if (i + 1) % args.alert_every == 0:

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

                alerts += 1

            file.write(json.dumps(record) + "\n")
            generated += 1

            if producer is not None:
                pending.append(
                    producer.send(args.topic, value=record)
                )

                if len(pending) >= args.batch_size:
                    for future in pending:
                        future.get(timeout=30)
                        acknowledged += 1

                    pending.clear()

            if generated % args.report_every == 0:
                elapsed = time.perf_counter() - start

                print(
                    f"Progress: {generated}/{args.count} | "
                    f"{generated / max(elapsed, 0.001):.2f} records/s"
                )

            if args.interval > 0:
                time.sleep(args.interval)

        if producer is not None:
            for future in pending:
                future.get(timeout=30)
                acknowledged += 1

            pending.clear()
            producer.flush(timeout=30)

finally:
    if producer is not None:
        producer.close(timeout=30)

    duration = time.perf_counter() - start

    print("=" * 60)
    print("LOAD TEST SUMMARY")
    print("Generated records:", generated)
    print("Kafka acknowledged records:", acknowledged)
    print("Expected simulated alerts:", alerts)
    print("Duration seconds:", round(duration, 3))
    print(
        "Throughput records/s:",
        round(generated / max(duration, 0.001), 2)
    )
    print("Saved file:", output_file)
    print("File size KB:", round(output_file.stat().st_size / 1024, 2))
    print("=" * 60)

if generated != args.count:
    raise RuntimeError("Incomplete generation")

if args.send and acknowledged != generated:
    raise RuntimeError("Incomplete Kafka delivery")

print("LOAD TEST COMPLETED SUCCESSFULLY")
