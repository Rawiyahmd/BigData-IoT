import json
import uuid
import random
import csv
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

run_id = uuid.uuid4().hex[:10]

folder = Path("generated_data") / f"collective_{run_id}"
folder.mkdir(parents=True, exist_ok=False)

records = []
manifest = []

for i in range(60):

    patient = i % 3
    cycle = i // 3

    profile = ["NORMAL", "ALERT", "MIXED"][patient]

    is_alert = (
        patient == 1 or
        (patient == 2 and cycle % 2 == 1)
    )

    record = {
        "record_id": str(uuid.uuid4()),
        "patient_id": f"SIM_{run_id}_{patient+1}",
        "heart_rate": 135 if is_alert else random.randint(75, 90),
        "pulse_rate": random.randint(75, 90),
        "respiratory_rate": random.randint(16, 20),
        "spo2": random.randint(96, 99),
        "time_seconds": i * 2,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "source": "SYNTHETIC_ACADEMIC_SIMULATION"
    }

    records.append(record)

    manifest.append([
        record["record_id"],
        record["patient_id"],
        profile,
        is_alert
    ])

with (folder / "records.jsonl").open("w", encoding="utf-8") as f:
    for record in records:
        f.write(json.dumps(record) + "\n")

with (folder / "manifest.csv").open(
    "w", newline="", encoding="utf-8"
) as f:
    writer = csv.writer(f)
    writer.writerow([
        "record_id", "patient_id",
        "profile", "simulated_alert"
    ])
    writer.writerows(manifest)

ids = {r["record_id"] for r in records}
patients = Counter(r["patient_id"] for r in records)
alerts = sum(row[3] for row in manifest)

assert len(records) == 60
assert len(ids) == 60
assert sorted(patients.values()) == [20, 20, 20]
assert alerts == 30

print("=" * 55)
print("MEDIPULSE - COLLECTIVE TEST")
print("=" * 55)
print("Mode: OFFLINE")
print("Total measurements:", len(records))
print("Unique IDs:", len(ids))
print("Patients:", len(patients))
print("Normal measurements:", 60-alerts)
print("Simulated alerts:", alerts)
print("Duplicates:", len(records)-len(ids))
print("Kafka messages sent: 0")
print("MQTT messages sent: 0")
print("Output:", folder)
print("=" * 55)
print("VALIDATION PASSED")
