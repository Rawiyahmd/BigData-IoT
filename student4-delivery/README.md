# MediPulse — Student 4 | Orchestration and monitoring

Academic simulation only — not for clinical use.

## Architecture

- Student 1: producer of BIDMC and simulated sensor measurements.
- Students 2/3: Kafka, S3-compatible Gold storage, Spark processing, ML and streaming.
- Student 4: Kafka consumer to PostgreSQL, Airflow Gold synchronization and daily reports, Grafana dashboard and alerting.
- Kafka delivers raw measurements; the Gold synchronization runs every minute and reads completed ML snapshots and committed Spark streaming files. Grafana queries PostgreSQL with a read-only account.

## Prerequisites

Docker Desktop with Compose, Git, Tailscale connectivity to the remote Kafka and S3 endpoints, and a read-only Gold access key. Use the existing project branch and Compose file. Copy `student4-delivery/.env.example` to `.env` only for a fresh installation; never overwrite a working `.env`. Set credentials locally. Check the Kafka broker address in the connector's Compose configuration matches the remote broker. Confirm the Airflow service receives the S3 environment variables.

```cmd
docker compose config --quiet
docker compose up -d
docker compose ps
```

Local Airflow: http://localhost:8085 ; Grafana: http://localhost:3000.

For a fresh database, create `medipulse` if absent and install the project schema. `schema.sql`, if included in this folder, is a schema-only export from the validated environment and is intended for an empty database, not for an existing installation. Create a local `grafana_reader` login and set a password interactively, then grant it CONNECT on medipulse, USAGE on public and SELECT on the monitoring tables. Use the credentials only in the Grafana data source; host `postgres:5432`, database `medipulse`. Do not commit credentials. Import the dashboard JSON and select the local PostgreSQL data source.

## Gold datasets

| Gold prefix | PostgreSQL table |
|---|---|
| medical_ml_predictions/ | remote_ml_predictions |
| medical_alerts_v2/ | medical_alerts |
| medical_ml_evaluation/ | medical_ml_evaluation |
| medical_ml_cluster_stats/ | medical_ml_cluster_stats |
| medical_streaming_metrics_v2/ | medical_streaming_metrics |

The sync validates the ML counts and reads the Spark metadata log for streaming outputs. Upserts update existing keys without introducing duplicates. Stream windows use `(patient_id, window_start, window_end)`. The job does not delete old rows; a future dataset reset or change of model/cluster set requires an explicit reconciliation policy. Pause the sync before a coordinated Gold ML overwrite and resume after publication. If the remote host is offline, the last successful PostgreSQL data remain available; pause the sync to avoid repeated failures.

## Validation finale — 11 décembre 2026

| Indicateur | Résultat vérifié |
|---|---:|
| Mesures PostgreSQL après le test final | 589 |
| Patients au dernier bilan | 5 |
| Prédictions du dernier recalcul ML | 588 |
| Anomalies statistiques | 29 (4,93 % des prédictions) |
| KMeans K | 3 |
| Clusters 0 / 1 / 2 | 511 / 65 / 12 |
| Silhouette | 0.810003396054209 |
| Seuil de distance | 3.3711523751171564 |
| Alertes après le test final | 31 |
| Fenêtres Streaming lors de la validation | 36 |
| Mesures agrégées dans ces fenêtres | 104 |
| Dashboard Grafana | 33 panneaux, 6 sections |
| Rapport CSV du 11 décembre, avant le test final | 120 mesures, 4 patients simulés |
| Notification Discord automatique | Reçue lors du test de bout en bout |

Le dernier test a ajouté une mesure synthétique SIM_PATIENT_01 (135 bpm, SpO2 96 %, respiration 18), avec une alerte HIGH_HEART_RATE. La chaîne Kafka → Spark → Gold → Airflow → PostgreSQL → Grafana → Discord a été validée. Les 588 prédictions correspondent au dernier recalcul avant ce test ; le rapport CSV de 120 mesures correspond également à un instantané antérieur. Un nouveau recalcul ML et une nouvelle génération du rapport seraient nécessaires pour y inclure la dernière mesure. Les métriques Streaming sont celles de la validation précédente : 36 fenêtres et 104 mesures agrégées, sans prétendre couvrir toutes les mesures brutes. Les fenêtres de 30 secondes et le watermark de 30 secondes peuvent expliquer des différences de couverture.

```cmd
docker exec medipulse-airflow airflow dags list
docker exec medipulse-postgres psql -U airflow -d medipulse -c "SELECT COUNT(*) FROM medical_sensors; SELECT COUNT(*) FROM remote_ml_predictions; SELECT COUNT(*) FROM medical_alerts; SELECT * FROM medical_ml_evaluation; SELECT * FROM medical_ml_cluster_stats; SELECT COUNT(*) FROM medical_streaming_metrics;"
```

## Reports and alerting

The daily report DAG is `medipulse_daily_report`. It writes CSV files in `/opt/airflow/reports/` using UTC dates. Trigger with the appropriate `report_date` parameter for a historical day. The dashboard refreshes regularly; the remote Gold synchronization is periodic, not instantaneous. Alerting uses simulated Spark alert records from PostgreSQL. Configure and test a local contact point; do not commit its tokens, webhook URLs or SMTP credentials. The recent-alert rule is a five-minute event-time check and does not guarantee one notification per alert or notification of older records imported after a long delay.

## Dashboard and alert-rule portability

Import `medipulse_dashboard.json` into a Grafana instance compatible with the V2 Resource dashboard format (the tested instance is 13.3.2). Create or map the PostgreSQL data source with read-only credentials. The exported `medipulse_alert_rules.json` is a separate rule configuration; verify its data-source UID, folder, dashboard/panel references and receiver mapping on the target instance. Recreate the Discord contact point named `MediPulse Discord` with a new private webhook. The webhook is intentionally not included. Test the restored configuration before relying on it. Historical dashboards require a time range including the test dates.

At the end of the distributed test, `medipulse_gold_sync` was paused before the remote host shut down. With the remote services online, resume with `docker exec medipulse-airflow airflow dags unpause medipulse_gold_sync`. Do not delete Docker volumes to restart the demo. The local CSV, screenshots and secrets are not required in the Git repository.

## Delivery

Include the DAGs, connector, Compose configuration, Dockerfile, non-secret environment template, database schema, dashboard JSON and this documentation. Keep `.env`, backups, authentication files, private tokens and raw medical records outside version control. The live environment was validated. A fresh installation and re-import of the exported configurations on a separate machine have not yet been tested.
