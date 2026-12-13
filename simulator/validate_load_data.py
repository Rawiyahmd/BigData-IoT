import argparse
import json
from collections import Counter
from pathlib import Path
from datetime import datetime

parser = argparse.ArgumentParser()
parser.add_argument("--file", required=True)
parser.add_argument("--expected-count", type=int, required=True)
parser.add_argument("--expected-patients", type=int, required=True)
parser.add_argument("--alert-every", type=int, default=17)
args = parser.parse_args()

path = Path(args.file)

required_fields = {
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

ids = set()
patients = Counter()
alerts_by_patient = Counter()
sources = Counter()

total = 0
duplicates = 0
missing = 0
invalid = 0
alerts = 0

with path.open(encoding="utf-8") as file:
    for line in file:
        total += 1

        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            invalid += 1
            continue

        if any(
            record.get(field) is None
            or record.get(field) == ""
            for field in required_fields
        ):
            missing += 1
            continue

        if any(
            type(record[field]) is not expected_type
            for field, expected_type in required_fields.items()
        ):
            invalid += 1
            continue

        try:
            timestamp = datetime.fromisoformat(
                record["event_time"].replace("Z", "+00:00")
            )
            if timestamp.tzinfo is None:
                raise ValueError("Missing timezone")
        except ValueError:
            invalid += 1
            continue

        if (
            not 0 <= record["spo2"] <= 100
            or record["heart_rate"] <= 0
            or record["pulse_rate"] <= 0
            or record["respiratory_rate"] <= 0
            or record["time_seconds"] < 0
        ):
            invalid += 1
            continue

        record_id = record["record_id"]
        patient_id = record["patient_id"]

        if record_id in ids:
            duplicates += 1

        ids.add(record_id)
        patients[patient_id] += 1
        sources[record["source"]] += 1

        is_alert = (
            record["heart_rate"] > 120
            or record["heart_rate"] < 50
            or record["spo2"] < 90
            or record["respiratory_rate"] > 30
        )

        if is_alert:
            alerts += 1
            alerts_by_patient[patient_id] += 1

print("=" * 60)
print("MEDIPULSE - DATA QUALITY REPORT")
print("=" * 60)
print("Total records:", total)
print("Unique records:", len(ids))
print("Duplicate records:", duplicates)
print("Records with missing fields:", missing)
print("Invalid records:", invalid)
print("Distinct patients:", len(patients))
print("Simulated alerts:", alerts)
print("Patients with alerts:", len(alerts_by_patient))
print("Data sources:", dict(sources))

print("\nPATIENT DISTRIBUTION")
for patient, count in sorted(patients.items()):
    print(patient, ":", count)

print("\nALERT DISTRIBUTION")
for patient, count in sorted(alerts_by_patient.items()):
    print(patient, ":", count)

assert total == args.expected_count
assert len(ids) == total
assert duplicates == 0
assert missing == 0
assert invalid == 0
assert len(patients) == args.expected_patients
assert max(patients.values()) - min(patients.values()) <= 1
assert alerts == args.expected_count // args.alert_every
assert sources == {"SYNTHETIC_LOAD_TEST": total}

print("=" * 60)
print("ALL DATA QUALITY TESTS PASSED")
print("=" * 60)
