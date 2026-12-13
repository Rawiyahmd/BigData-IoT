# MediPulse - IoT Data Simulation

## Overview

This module provides synthetic patient monitoring data
for functional demonstrations and Big Data scalability tests.

All generated measurements are intended exclusively
for academic simulation.

## Components

| Script | Purpose |
|---|---|
| live_simulator.py | Real-time patient monitoring simulation |
| load_simulator.py | High-throughput synthetic data generation |
| validate_load_data.py | Data quality and integrity validation |

## Requirements

- Python 3.8+
- kafka-python for Kafka delivery
- Running Kafka broker for live ingestion

## Local load test

python simulator/load_simulator.py --patients 10 --count 1000

## Kafka load test

python simulator/load_simulator.py --patients 50 --count 10000 --send --broker localhost:9092 --topic medical_sensors_load_test

The load simulator only permits dedicated load-test topics.

## Data Quality

Validation includes:

- Record uniqueness
- Missing values
- Schema consistency
- Timestamp validation
- Patient distribution
- Synthetic alert distribution

## Initial Benchmark

| Metric | Result |
|---|---:|
| Patients | 10 |
| Generated records | 1000 |
| Unique records | 1000 |
| Duplicate records | 0 |
| Missing records | 0 |
| Invalid records | 0 |
| Synthetic alerts | 58 |
| Generation duration | 0.029 seconds |
| Local throughput | 34969.68 records/s |
| JSONL file size | 257.83 KB |

All data quality tests passed.

The reported throughput measures local generation only,
not Kafka delivery or Spark processing.

## Scalability Targets

- 10 patients / 1,000 records
- 50 patients / 10,000 records

## Integration

The generated schema is compatible with the MediPulse
Kafka, Spark and Hudi pipeline.

Kafka delivery and end-to-end load testing remain
to be validated.

## Kafka Scalability Benchmark

Test date: December 13, 2026.

Both tests used isolated Kafka topics with three
partitions and a replication factor of one.

| Metric | Test 1 | Test 2 |
|---|---:|---:|
| Patients | 10 | 50 |
| Generated records | 1000 | 10000 |
| Kafka acknowledged records | 1000 | 10000 |
| Unique JSONL records | 1000 | 10000 |
| Duplicate JSONL records | 0 | 0 |
| Missing fields | 0 | 0 |
| Invalid records | 0 | 0 |
| Synthetic alerts | 58 | 588 |
| Duration (seconds) | 3.271 | 8.985 |
| Throughput (records/s) | 305.72 | 1112.94 |
| File size (KB) | 257.83 | 2578.35 |

### Kafka Partition Distribution

| Partition | Test 1 | Test 2 |
|---|---:|---:|
| Partition 0 | 345 | 3372 |
| Partition 1 | 341 | 3337 |
| Partition 2 | 314 | 3291 |
| Total | 1000 | 10000 |

### Validation Results

- All Kafka messages acknowledged.
- All local JSONL data quality tests passed.
- Balanced distribution across Kafka partitions.
- Dedicated load-test topics used.
- Final scalability target: 50 patients and 10000 records.

### Limitations

These benchmarks measure data generation and Kafka
delivery, not end-to-end Lakehouse performance.

Spark and Hudi ingestion benchmarks remain pending.
Synthetic alerts are for academic simulation only.

