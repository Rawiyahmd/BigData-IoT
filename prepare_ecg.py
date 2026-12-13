import wfdb
import pandas as pd
import numpy as np
from pathlib import Path

files = sorted(Path("datasets/mitbih").glob("*.hea"))
rows = []

beat_symbols = set("NLRBAaJSVrFejnE/fQ")

for file in files:
    path = str(file.with_suffix(""))
    r = wfdb.rdrecord(path)
    a = wfdb.rdann(path, "atr")

    channel = r.sig_name.index("MLII") if "MLII" in r.sig_name else 0
    signal = r.p_signal[:, channel]
    fs = r.fs

    previous = None

    for sample, symbol in zip(a.sample, a.symbol):

        if symbol not in beat_symbols:
            continue

        rr = (sample - previous) / fs if previous is not None else None
        previous = sample

        start = sample - int(0.2 * fs)
        end = sample + int(0.4 * fs)

        if start < 0 or end > len(signal) or rr is None:
            continue

        segment = signal[start:end]

        if not np.isfinite(segment).all():
            continue

        rows.append({
            "record_id": file.stem,
            "subject_group": "201_202" if file.stem in ("201","202") else file.stem,
            "sample_index": int(sample),
            "lead": r.sig_name[channel],
            "rr_interval": round(rr, 5),
            "mean_amplitude": np.mean(segment),
            "std_amplitude": np.std(segment),
            "max_amplitude": np.max(segment),
            "min_amplitude": np.min(segment),
            "peak_to_peak": np.ptp(segment),
            "energy": np.mean(segment ** 2),
            "beat_symbol": symbol
        })

    print("Processed recording:", file.stem)

df = pd.DataFrame(rows)

output = Path("datasets/processed")
output.mkdir(parents=True, exist_ok=True)

df.to_csv(output / "mitbih_features.csv", index=False)

print("=" * 50)
print("MEDIPULSE - ECG FEATURE EXTRACTION")
print("=" * 50)
print("Recordings:", df["record_id"].nunique())
print("Subject groups:", df["subject_group"].nunique())
print("Total extracted beats:", len(df))
print("Missing values:", df.isna().sum().sum())
print("Duplicate beats:", df.duplicated(["record_id","sample_index"]).sum())
print("Class distribution:")
print(df["beat_symbol"].value_counts())
print("Saved: datasets/processed/mitbih_features.csv")
print("FEATURE EXTRACTION COMPLETED")
