import os
import json
import psycopg2
from kafka import KafkaConsumer

# Configuration Kafka
consumer = KafkaConsumer(
    "medical_sensors",
    bootstrap_servers=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
    ),
    group_id="medipulse-student4",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(
        x.decode("utf-8")
    )
)

# Connexion PostgreSQL
conn = psycopg2.connect(
    host="medipulse-postgres",
    port=5432,
    database="medipulse",
    user="airflow",
    password=os.environ["POSTGRES_PASSWORD"]
)

query = """
INSERT INTO medical_sensors (
    record_id,
    patient_id,
    heart_rate,
    pulse_rate,
    respiratory_rate,
    spo2,
    time_seconds,
    event_time,
    source
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (record_id) DO NOTHING;
"""

print("MediPulse Connector started!", flush=True)

try:
    while True:
        batches = consumer.poll(
            timeout_ms=1000,
            max_records=100
        )

        if not batches:
            continue

        with conn:
            with conn.cursor() as cursor:
                for messages in batches.values():
                    for message in messages:
                        data = message.value

                        cursor.execute(query, (
                            data["record_id"],
                            data["patient_id"],
                            data["heart_rate"],
                            data["pulse_rate"],
                            data["respiratory_rate"],
                            data["spo2"],
                            data["time_seconds"],
                            data["event_time"],
                            data["source"]
                        ))

                        print(
                            f"Processed: {data['record_id']}",
                            flush=True
                        )

        # Confirmer Kafka après validation PostgreSQL
        consumer.commit()

except KeyboardInterrupt:
    print("Connector stopped.")

finally:
    consumer.close()
    conn.close()