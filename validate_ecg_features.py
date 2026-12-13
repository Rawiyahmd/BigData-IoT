import pandas as pd
import numpy as np
from pathlib import Path

path = Path("datasets/processed/mitbih_features.csv")
df = pd.read_csv(path, dtype={"subject_group": str, "record_id": str})

features = [
    "rr_interval", "mean_amplitude", "std_amplitude",
    "max_amplitude", "min_amplitude", "peak_to_peak", "energy"
]

checks = {
    "Correct row count": len(df) == 109420,
    "All recordings": df.record_id.nunique() == 48,
    "All subjects": df.subject_group.nunique() == 47,
    "No missing values": not df.isna().any().any(),
    "No duplicate beats": not df.duplicated(["record_id","sample_index"]).any(),
    "Finite features": np.isfinite(df[features]).all().all(),
    "Positive RR intervals": (df.rr_interval > 0).all(),
    "Valid amplitudes": (df.max_amplitude >= df.min_amplitude).all(),
    "Label count": df.beat_symbol.nunique() == 15
}

print("=== MEDIPULSE ML DATASET VALIDATION ===")

for name, result in checks.items():
    print(name, ":", "PASS" if result else "FAIL")

print("Total heartbeats:", len(df))
print("Features:", len(features))
print("File size MB:", round(path.stat().st_size/1048576,2))
print("Tests passed:", sum(checks.values()), "/", len(checks))
print("VALIDATION PASSED" if all(checks.values()) else "REVIEW REQUIRED")

