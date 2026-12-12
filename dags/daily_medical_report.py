import os
import csv
from datetime import date, timedelta
from pathlib import Path

import pendulum
import psycopg2

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="medipulse_daily_report",
    description="Daily medical report per patient",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 11, 21, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"report_date": ""},
    tags=["MediPulse", "Medical", "Student4"]
)
def daily_medical_report():

    @task
    def generate_report():

        context = get_current_context()

        selected_date = context["params"]["report_date"]

        if selected_date:
            report_date = date.fromisoformat(selected_date)
        else:
            end = context.get("data_interval_end")
            end = end or pendulum.now("UTC")
            report_date = end.in_timezone("UTC").date() - timedelta(days=1)

        conn = psycopg2.connect(
            host="medipulse-postgres",
            port=5432,
            database="medipulse",
            user="airflow",
            password=os.environ["POSTGRES_PASSWORD"]
        )

        query = """
        SELECT
            patient_id,
            COUNT(*) AS total_measurements,
            ROUND(AVG(heart_rate)::numeric, 2) AS avg_heart_rate,
            MIN(heart_rate) AS min_heart_rate,
            MAX(heart_rate) AS max_heart_rate,
            ROUND(AVG(pulse_rate)::numeric, 2) AS avg_pulse_rate,
            ROUND(AVG(respiratory_rate)::numeric, 2) AS avg_respiratory_rate,
            ROUND(AVG(spo2)::numeric, 2) AS avg_spo2,
            MIN(spo2) AS min_spo2,
            MAX(spo2) AS max_spo2
        FROM medical_sensors
        WHERE (event_time AT TIME ZONE 'UTC')::date = %s
        GROUP BY patient_id
        ORDER BY patient_id;
        """

        try:
            with conn.cursor() as cursor:
                cursor.execute(query, (report_date,))
                rows = cursor.fetchall()
                columns = [desc[0] for desc in cursor.description]
        finally:
            conn.close()

        report_dir = Path("/opt/airflow/reports")
        report_dir.mkdir(parents=True, exist_ok=True)

        report_file = report_dir / f"medical_report_{report_date}.csv"

        with report_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["report_date"] + columns)

            for row in rows:
                writer.writerow([report_date] + list(row))

        print(f"Report date: {report_date}")
        print(f"Patients: {len(rows)}")
        print(f"Total measurements: {sum(row[1] for row in rows)}")
        print(f"Report generated: {report_file}")

        if not rows:
            print("WARNING: No measurements for this date.")

        return str(report_file)

    generate_report()


daily_medical_report()