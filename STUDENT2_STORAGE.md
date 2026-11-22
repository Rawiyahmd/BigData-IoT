# Student 2 – Data Lake and Lakehouse Documentation

## 1. Overview

This document describes the Data Lake and Lakehouse implementation for the Medical Remote Monitoring project.

The objective is to collect medical sensor records from Kafka, store raw data in the Bronze layer, and clean and organize the data in the Silver layer using Apache Spark and Apache Hudi.

## 2. Technologies Used

| Technology | Version / Purpose |
|---|---|
| Apache Kafka | 4.1.1 – Data ingestion |
| Apache Spark | 3.5.3 – Data processing |
| Apache Hudi | 1.2.1 – Lakehouse storage |
| Silo | S3-compatible object storage |
| Hadoop AWS | 3.3.4 – S3A connectivity |
| Docker Compose | Container management |

## 3. Architecture

The implemented data flow is:

1. Kafka receives medical sensor records.
2. Spark reads records from the `medical_sensors` Kafka topic.
3. Spark writes the records into the Bronze Hudi table.
4. Spark reads Bronze, applies basic data-quality operations, and writes the Silver Hudi table.
5. The Gold bucket is available for future analytical outputs.

## 4. Storage Configuration

The S3-compatible storage service is accessible through:

- Endpoint: `http://minio:9000` inside Docker.
- Console: `http://localhost:9001`.

Three buckets have been created:

| Bucket | Purpose |
|---|---|
| bronze | Raw medical records |
| silver | Cleaned medical records |
| gold | Future analytical results |

### Hudi table locations

**Bronze:**
`s3a://bronze/medical_sensor_bronze`

**Silver:**
`s3a://silver/medical_sensor_silver`

## 5. Medical Data Schema

Each record contains:

| Field | Description |
|---|---|
| record_id | Unique record identifier |
| patient_id | Patient identifier |
| heart_rate | Heart rate |
| pulse_rate | Pulse rate |
| respiratory_rate | Respiratory rate |
| spo2 | Oxygen saturation |
| time_seconds | Time measurement |
| event_time | Record timestamp |
| source | Data source |

The current dataset contains 468 historical BIDMC records.

## 6. Hudi Configuration

Both Bronze and Silver tables use:

- Table type: Copy-on-Write
- Record key: `record_id`
- Partition field: `patient_id`
- Precombine field: `time_seconds`
- Write operation: Upsert
- Hive-style partitioning: Enabled

## 7. Implemented Scripts

| Script | Responsibility |
|---|---|
| `test_spark_kafka.py` | Tests Spark connectivity to Kafka |
| `kafka_to_hudi.py` | Reads Kafka records and writes Bronze |
| `verify_medical_bronze.py` | Verifies Bronze records |
| `bronze_to_silver.py` | Cleans Bronze data and writes Silver |
| `verify_medical_silver.py` | Verifies Silver records |

## 8. Data Processing

### Kafka to Bronze

The `kafka_to_hudi.py` script:

- Reads from the `medical_sensors` topic.
- Parses JSON records using a predefined schema.
- Filters records with missing record identifiers.
- Writes the records into the Bronze Hudi table.

The current implementation uses Spark Structured Streaming with `availableNow=True`. It processes the available Kafka records and terminates.

### Bronze to Silver

The `bronze_to_silver.py` script:

- Reads the Bronze Hudi table.
- Removes records with missing essential identifiers and measurements.
- Removes duplicate records using `record_id`.
- Writes the cleaned data into the Silver Hudi table.

## 9. Verification and Testing

The following tests were successfully completed:

- Kafka connectivity from Spark.
- Reading medical records from Kafka.
- Writing records into Bronze.
- Reading records from Bronze.
- Bronze-to-Silver transformation.
- Reading records from Silver.
- Data-quality checks for null identifiers.
- Persistence verification after restarting Docker containers.

**Verified result:** 468 records in Bronze and 468 records in Silver.

## 10. Running the Project

Start the infrastructure from the project root:

```powershell
docker compose up -d
```

Check running containers:

```powershell
docker ps
```

Run Kafka-to-Bronze ingestion:

```powershell
docker run --rm --network medical-monitoring_default `
  -v "${PWD}\scripts:/opt/spark/scripts" `
  -v "${PWD}\checkpoints:/opt/spark/checkpoints" `
  medical-spark-hudi:1.1 `
  /opt/spark/bin/spark-submit /opt/spark/scripts/kafka_to_hudi.py
```

Run Bronze-to-Silver transformation:

```powershell
docker run --rm --network medical-monitoring_default `
  -v "${PWD}\scripts:/opt/spark/scripts" `
  medical-spark-hudi:1.1 `
  /opt/spark/bin/spark-submit /opt/spark/scripts/bronze_to_silver.py
```

Verify the tables using:

- `verify_medical_bronze.py`
- `verify_medical_silver.py`

Stop the infrastructure without deleting persistent volumes:

```powershell
docker compose down
```

**Note:** The Spark image `medical-spark-hudi:1.1` must be built locally before running these commands. Configure the S3 credentials in the scripts for the local environment without sharing them publicly.

## 11. Student 2 Responsibilities

The Student 2 contribution includes:

- S3-compatible storage configuration.
- Bronze and Silver bucket organization.
- Apache Hudi table creation and management.
- Kafka-to-Bronze ingestion integration.
- Bronze-to-Silver data cleaning.
- Data verification and persistence testing.

**Current status:** Bronze and Silver Lakehouse implementation completed and pushed to the `student2-storage` GitHub branch.