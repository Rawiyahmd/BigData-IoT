# MediPulse — MQTT Integration Test

## Student 1 — Data Ingestion

Test date: 17 December 2026

## Objective

Validate MQTT communication between the Python
publisher, Mosquitto broker and MQTT-Kafka bridge.

## Architecture

Python Simulator → MQTT Publisher → Mosquitto → MQTT-Kafka Bridge

## Technical Configuration

- Python 3.15.2
- Mosquitto
- paho-mqtt 2.2.0
- kafka-python 3.0.13
- MQTT QoS 1
- MQTT topic: medipulse/constantes
- Kafka target: medical_sensors
- Execution mode: DRY RUN

## Experimental Results

| Metric | Result |
|---|---:|
| Generated measurements | 60 |
| Simulated patients | 3 |
| Unique generated IDs | 60 |
| Generated duplicates | 0 |
| Normal scenarios | 30 |
| Simulated abnormal scenarios | 30 |
| MQTT acknowledgements | 60 |
| Valid bridge receptions | 60 |
| MQTT acknowledgement rate | 100% |
| Kafka acknowledgements | 0 |

## Test Evidence

Publisher output:

    MQTT acknowledged: 60

Bridge output:

    Valid records received: 60
    Kafka acknowledged: 0

## Dataset

Batch ID: collective_e8fe8d3498

- records.jsonl
- manifest.csv

## Conclusion

The local MQTT communication test passed successfully.

The bridge received 60 valid measurements.
Kafka forwarding was intentionally disabled.

Record-level reconciliation and collective
end-to-end integration remain pending.
