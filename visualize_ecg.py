import wfdb
import matplotlib.pyplot as plt
import numpy as np
from pathlib import Path

record = wfdb.rdrecord("datasets/mitbih/100")
ann = wfdb.rdann("datasets/mitbih/100", "atr")

fs = record.fs
signal = record.p_signal[:, 0]

center = ann.sample[ann.symbol.index("V")]
start = max(0, center - int(5 * fs))
end = min(len(signal), center + int(5 * fs))

fig, ax = plt.subplots(figsize=(14, 5))

ax.plot(
    np.arange(start, end) / fs,
    signal[start:end],
    color="#17365D",
    linewidth=1.3
)

colors = {"N": "#059669", "A": "#F59E0B", "V": "#DC2626"}
labels = {"N": "Normal", "A": "Atrial premature", "V": "Ventricular premature"}
seen = set()

for sample, symbol in zip(ann.sample, ann.symbol):
    if start <= sample < end and symbol in colors:
        ax.scatter(
            sample / fs, signal[sample],
            color=colors[symbol], s=65, zorder=5,
            label=labels[symbol] if symbol not in seen else None
        )
        seen.add(symbol)

ax.set_title("MediPulse | ECG Signal Analysis", fontsize=19, weight="bold")
ax.set_xlabel("Time (seconds)")
ax.set_ylabel("Amplitude (" + record.units[0] + ")")
ax.grid(alpha=0.18)
ax.legend()
fig.text(0.5, 0.015, "Source: PhysioNet MIT-BIH Arrhythmia Database | Record 100 | MLII | 360 Hz", ha="center", color="#64748B")

Path("reports").mkdir(exist_ok=True)
plt.tight_layout(rect=[0, 0.05, 1, 1])
plt.savefig("reports/ECG_Analysis.png", dpi=300, bbox_inches="tight")
print("ECG graph saved successfully")
plt.show()
