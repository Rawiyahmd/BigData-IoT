# MediPulse — Student 4 | Orchestration and Monitoring

Academic simulation only — not for clinical use.

## Architecture

- Student 1: BIDMC dataset, simulated sensor measurements and Kafka ingestion.
- Student 2: Kafka, Silo, Bronze, Silver and Apache Hudi.
- Student 3: Spark SQL, Structured Streaming, K-Means, alerts and MIT-BIH ECG classification using Weighted Random Forest.
- Student 4: Kafka-to-PostgreSQL connector, Airflow synchronization, daily patient reports, Grafana monitoring and Discord notifications.

The monitoring component uses two data flows:

1. Kafka → PostgreSQL → Grafana for incoming sensor measurements.
2. Spark → Gold/Silo → Airflow → PostgreSQL → Grafana for analytical results.

The ECG classification results are offline dataset evaluation results, not real-time clinical predictions.

## Prerequisites and startup

Docker Desktop, Compose, Git, Tailscale and read-only access to the remote Gold bucket.

Use the existing project configuration. Copy `student4-delivery/.env.example` to `.env` only for a fresh installation. Never overwrite a working `.env` or commit credentials.

```cmd
docker compose config --quiet
docker compose up -d
docker compose ps
```

Services:

| Service | Version | Access |
|---|---|---|
| PostgreSQL | 16 | postgres:5432 |
| Apache Airflow | 3.3.1 | http://localhost:8085 |
| Grafana | 13.3.2 | http://localhost:3000 |
| Kafka connector | 1.0 | Internal Docker service |

Remote Kafka topic: `medical_sensors`.

The connector consumes only this exact production topic, excluding load-test topics.

## Database and data sources

For a fresh installation, create the `medipulse` database, restore `schema.sql`, create the local `grafana_reader` role and configure read-only access.

The schema export does not contain credentials or database privileges. It is intended for an empty database, not an existing installation.

Grafana PostgreSQL connection:

- Host: `postgres:5432`
- Database: `medipulse`
- User: `grafana_reader`

## Gold datasets

| Gold prefix | PostgreSQL table |
|---|---|
| medical_ml_predictions/ | remote_ml_predictions |
| medical_alerts_v2/ | medical_alerts |
| medical_ml_evaluation/ | medical_ml_evaluation |
| medical_ml_cluster_stats/ | medical_ml_cluster_stats |
| medical_streaming_metrics_v2/ | medical_streaming_metrics |
| medical_ecg_predictions/ | medical_ecg_predictions |
| medical_ecg_evaluation/ | medical_ecg_evaluation |
| medical_ecg_confusion_matrix/ | medical_ecg_confusion_matrix |

Raw sensor measurements are stored in `medical_sensors`.

After restoring the schema, grant the existing `grafana_reader` role SELECT on all required monitoring tables, including the three ECG tables.

## Airflow orchestration

| DAG | Schedule | Function |
|---|---|---|
| medipulse_daily_report | Daily | Patient CSV reports |
| medipulse_gold_sync | Every minute | Gold alerts, streaming and K-Means results |
| medipulse_ecg_sync | Every 5 minutes | ECG predictions, evaluation and confusion matrix |

The synchronization DAGs read Gold outputs produced by upstream Spark jobs. They do not currently launch the complete upstream Bronze/Silver/Spark pipeline.

The Gold synchronization validates completed ML exports and committed Spark streaming files.

The ECG synchronization validates `_SUCCESS` markers, unique keys, prediction counts, evaluation accuracy and confusion matrix counts.

Both synchronization processes use PostgreSQL upserts to avoid duplicate records. The ECG sync rejects an inconsistent snapshot and does not automatically delete older keys.

Pause synchronization during coordinated Gold rewrites if necessary. Resume it after validation.

## Validation — December 11, 2026

| Indicator | Verified historical result |
|---|---:|
| Sensor measurements after Discord test | 589 |
| Patients | 5 |
| K-Means predictions before Discord test | 588 |
| Statistical anomalies | 29 |
| Anomaly rate | 4.93% |
| Clusters 0 / 1 / 2 | 511 / 65 / 12 |
| Silhouette score | 0.810003396054209 |
| Distance threshold | 3.3711523751171564 |
| Medical alerts | 31 |
| Streaming windows | 36 |
| Aggregated measurements | 104 |
| Daily CSV report before final injection | 120 measurements |
| Automatic Discord notification | Validated |

The Discord test used a new synthetic measurement and generated a HIGH_HEART_RATE alert. The end-to-end notification flow was validated.

These results represent dated test snapshots, not current permanent totals. Later simulations added new measurements. Bronze, Silver, Gold and PostgreSQL counts must be reconciled during collective integration.

Streaming aggregates use 30-second event-time windows and a 30-second watermark.

## ECG classification integration — December 16, 2026

Student 3 published three MIT-BIH ECG outputs in Gold using Spark 3.5.3.

Student 4 integrated these results into PostgreSQL, Airflow and Grafana.

| Indicator | Verified result |
|---|---:|
| ECG predictions | 19,398 |
| Unique record keys | 19,398 |
| Model | Weighted Random Forest |
| Accuracy | 68.89% |
| Weighted precision | 66.08% |
| Weighted recall | 68.89% |
| Weighted F1-score | 67.15% |
| Abnormal-class precision | 37.27% |
| Abnormal-class recall | 27.06% |
| Abnormal-class F1-score | 31.35% |

Confusion matrix:

| Actual / Predicted | Normal | Abnormal |
|---|---:|---:|
| Normal | 11,986 | 2,319 |
| Abnormal | 3,715 | 1,378 |

Validation completed:

- Remote Gold access.
- Three PostgreSQL ECG tables created.
- Manual ECG synchronization successful.
- Scheduled ECG synchronization successful.
- No duplicate prediction keys.
- Consistent evaluation and confusion matrix totals.

The low abnormal-class recall is an important model limitation. These results are for academic evaluation only.

## Grafana dashboard

MediPulse - Final Dashboard

- Original dashboard UID: `adtrmq7`.
- 40 panels organized into seven sections in the consolidated export.
- Existing alert-linked panel identifiers preserved.
- Seven additional ECG panels:
  - Model Accuracy.
  - Weighted Precision.
  - Weighted Recall.
  - Weighted F1-Score.
  - ECG Confusion Matrix.
  - ECG Predicted Classes.
  - Classification Performance by Class.

The ECG panels are independent of the live patient and time-range filters because the MIT-BIH evaluation dataset is separate from the simulated patient monitoring stream.

## Reports and alerting

The DAG `medipulse_daily_report` generates CSV patient reports under `/opt/airflow/reports/` using UTC dates.

The optional `report_date` parameter allows historical reports.

Grafana queries PostgreSQL using read-only credentials and sends notifications to the Discord contact point.

Configure the Discord webhook privately. Never commit webhook URLs or tokens.

Alert notifications use a recent-event check and do not guarantee one notification per alert or notification of historical records.

## Verification commands

```cmd
docker exec medipulse-airflow airflow dags list
docker exec medipulse-airflow airflow dags list-import-errors
```

```cmd
docker exec medipulse-postgres psql -U airflow -d medipulse -c "SELECT COUNT(*) FROM medical_sensors; SELECT COUNT(*) FROM medical_alerts; SELECT COUNT(*) FROM remote_ml_predictions;"
```

```cmd
docker exec medipulse-postgres psql -U airflow -d medipulse -c "SELECT COUNT(*), COUNT(DISTINCT record_key) FROM medical_ecg_predictions; SELECT * FROM medical_ecg_evaluation; SELECT * FROM medical_ecg_confusion_matrix;"
```

Expected ECG log:

```text
ECG predictions synchronized: 19398
ECG evaluation synchronized: 1
ECG confusion matrix synchronized: 4
ECG SYNC SUCCESSFUL
```

## Deliverables

- `docker-compose.yml`
- `Dockerfile.connector`
- `kafka_to_postgres.py`
- `dags/daily_medical_report.py`
- `dags/medipulse_gold_sync.py`
- `dags/medipulse_ecg_sync.py`
- `student4-delivery/schema.sql`
- `student4-delivery/medipulse_dashboard.json`
- `student4-delivery/medipulse_alert_rules.json`
- `student4-delivery/.env.example`
- `student4-delivery/README.md`

Import the dashboard into a Grafana instance compatible with the V2 Resource format. Verify the data-source UID, dashboard and panel references, alert-rule folder and notification receiver mapping.

Recreate the private `MediPulse Discord` contact point on the target instance.

Do not commit `.env`, passwords, private keys, webhook URLs, backups or raw medical records.

## Final integration status

Student 4 functionality has been tested in the existing distributed environment.

Remaining collective work:

- Reconcile the latest Bronze, Silver, Gold and PostgreSQL data.
- Verify the current production Spark alert and streaming pipeline.
- Retest the consolidated dashboard and Discord notifications.
- Complete unified Docker Compose integration.
- Validate a fresh installation and restored configurations.
- Perform the final four-student end-to-end demonstration.

This version is a validated individual checkpoint before the final collective integration.
