import wfdb
from pathlib import Path
from collections import Counter

files = sorted(Path("datasets/mitbih").glob("*.hea"))
counts = Counter()
valid = 0

for file in files:
    path = str(file.with_suffix(""))
    record = wfdb.rdrecord(path)
    ann = wfdb.rdann(path, "atr")
    counts.update(ann.symbol)
    valid += 1

print("=" * 45)
print("MEDIPULSE - MIT-BIH DATASET REPORT")
print("=" * 45)
print("Readable recordings:", valid)
print("Total annotations:", sum(counts.values()))
print("Annotation distribution:")

for symbol, count in counts.most_common():
    print(f"{symbol}: {count}")

print("=" * 45)
print("ALL RECORDINGS READ SUCCESSFULLY")
