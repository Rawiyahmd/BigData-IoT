import io
import math
import os
from collections import Counter
from contextlib import closing
from datetime import timedelta

import boto3
import pendulum
import psycopg2
import pyarrow.parquet as pq
from airflow.sdk import dag, task
from botocore.config import Config
from psycopg2.extras import Json, execute_values


PRED = "medical_ecg_predictions"
EVAL = "medical_ecg_evaluation"
MATRIX = "medical_ecg_confusion_matrix"

SOURCES = {
    PRED: (
        (
            "record_key", "record_id", "subject_group",
            "sample_index", "lead", "beat_symbol",
            "label", "prediction", "probability"
        ),
        ("record_key",),
    ),
    EVAL: (
        (
            "model_name", "accuracy", "precision",
            "recall", "f1_score", "test_count",
            "normal_precision", "normal_recall",
            "normal_f1", "abnormal_precision",
            "abnormal_recall", "abnormal_f1"
        ),
        ("model_name",),
    ),
    MATRIX: (
        ("actual_label", "predicted_label", "count"),
        ("actual_label", "predicted_label"),
    ),
}


def inventory(s3, bucket, table):
    prefix = table + "/"
    objects = {}

    for page in s3.get_paginator(
        "list_objects_v2"
    ).paginate(Bucket=bucket, Prefix=prefix):

        for obj in page.get("Contents", []):
            key = obj["Key"]

            if key == prefix + "_SUCCESS" or (
                key.endswith(".parquet")
                and "/_temporary/" not in key
            ):
                objects[key] = (
                    obj["ETag"],
                    obj["Size"],
                    obj["LastModified"]
                )

    if prefix + "_SUCCESS" not in objects:
        raise RuntimeError(
            f"Missing completed export marker: {prefix}_SUCCESS"
        )

    if not any(key.endswith(".parquet") for key in objects):
        raise RuntimeError(f"No Parquet files in {prefix}")

    return objects


def read_snapshot(s3, bucket, table, objects):
    columns, _ = SOURCES[table]
    rows = []

    for key in sorted(objects):
        if not key.endswith(".parquet"):
            continue

        with closing(
            s3.get_object(Bucket=bucket, Key=key)["Body"]
        ) as body:

            parquet = pq.ParquetFile(
                io.BytesIO(body.read())
            )

            missing = set(columns) - set(
                parquet.schema_arrow.names
            )

            if missing:
                raise ValueError(
                    f"{table}: missing columns {sorted(missing)}"
                )

            for batch in parquet.iter_batches(
                columns=list(columns),
                batch_size=1000
            ):
                rows.extend(batch.to_pylist())

    return rows


def validate(snapshots):
    for table, rows in snapshots.items():
        _, keys = SOURCES[table]
        seen = set()

        if not rows:
            raise ValueError(f"{table}: empty snapshot")

        for row in rows:
            key = tuple(row[k] for k in keys)

            if any(v is None or v == "" for v in key) or key in seen:
                raise ValueError(
                    f"{table}: null or duplicate primary key"
                )

            seen.add(key)

    predictions = snapshots[PRED]
    evaluations = snapshots[EVAL]
    matrix = snapshots[MATRIX]

    if len(evaluations) != 1 or len(matrix) != 4:
        raise ValueError(
            "Expected one evaluation and four confusion matrix rows"
        )

    if any(
        r["label"] not in (0.0, 1.0)
        or r["prediction"] not in (0.0, 1.0)
        or r["probability"] is None
        for r in predictions
    ):
        raise ValueError(
            "Invalid label, prediction or missing probability"
        )

    evaluation = evaluations[0]

    if evaluation["test_count"] != len(predictions):
        raise ValueError(
            "Evaluation test_count differs from prediction count"
        )

    metrics = (
        "accuracy", "precision", "recall", "f1_score",
        "normal_precision", "normal_recall", "normal_f1",
        "abnormal_precision", "abnormal_recall", "abnormal_f1"
    )

    if any(
        evaluation[m] is None
        or not math.isfinite(evaluation[m])
        or not 0 <= evaluation[m] <= 1
        for m in metrics
    ):
        raise ValueError("Invalid evaluation metrics")

    if any(
        r["count"] is None or r["count"] < 0
        for r in matrix
    ):
        raise ValueError("Invalid confusion matrix counts")

    if sum(r["count"] for r in matrix) != len(predictions):
        raise ValueError("Confusion matrix total mismatch")

    pairs = Counter(
        (r["label"], r["prediction"])
        for r in predictions
    )

    expected_counts = sorted(
        pairs[(a, b)]
        for a in (0.0, 1.0)
        for b in (0.0, 1.0)
    )

    if sorted(r["count"] for r in matrix) != expected_counts:
        raise ValueError(
            "Confusion matrix counts disagree with predictions"
        )

    accuracy = (
        pairs[(0.0, 0.0)] + pairs[(1.0, 1.0)]
    ) / len(predictions)

    if not math.isclose(
        evaluation["accuracy"], accuracy, abs_tol=1e-8
    ):
        raise ValueError("Published accuracy mismatch")


def upsert_snapshot(cur, table, rows):
    columns, keys = SOURCES[table]
    values = []

    for row in rows:
        values.append(
            tuple(
                Json(row[c]) if c == "probability" else row[c]
                for c in columns
            )
        )

    assignments = ", ".join(
        f"{c}=EXCLUDED.{c}"
        for c in columns
        if c not in keys
    )

    sql = (
        f"INSERT INTO {table} "
        f"({', '.join(columns)}) VALUES %s "
        f"ON CONFLICT ({', '.join(keys)}) "
        f"DO UPDATE SET {assignments}"
    )

    execute_values(
        cur, sql, values, page_size=1000
    )

    cur.execute(f"SELECT COUNT(*) FROM {table}")
    stored_count = cur.fetchone()[0]

    if stored_count != len(rows):
        raise RuntimeError(
            f"{table}: older keys absent from new snapshot. "
            "No automatic deletion. Transaction rolled back."
        )


def sync_ecg():
    bucket = os.environ["S3_BUCKET"]

    if bucket != "gold":
        raise RuntimeError("Expected production bucket gold")

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.environ["S3_REGION"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=60,
            retries={"max_attempts": 3},
        ),
    )

    try:
        before = {
            table: inventory(s3, bucket, table)
            for table in SOURCES
        }

        snapshots = {
            table: read_snapshot(
                s3, bucket, table, before[table]
            )
            for table in SOURCES
        }

        after = {
            table: inventory(s3, bucket, table)
            for table in SOURCES
        }

        if before != after:
            raise RuntimeError(
                "Gold ECG export changed during read"
            )

        validate(snapshots)

    finally:
        s3.close()

    with closing(
        psycopg2.connect(
            host="postgres",
            port=5432,
            database="medipulse",
            user="airflow",
            password=os.environ["POSTGRES_PASSWORD"],
            connect_timeout=10,
        )
    ) as conn:

        with conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL TIME ZONE 'UTC'")

                for table, rows in snapshots.items():
                    upsert_snapshot(cur, table, rows)

    print(
        f"ECG predictions synchronized: {len(snapshots[PRED])}",
        flush=True
    )

    print(
        f"ECG evaluation synchronized: {len(snapshots[EVAL])}",
        flush=True
    )

    print(
        f"ECG confusion matrix synchronized: {len(snapshots[MATRIX])}",
        flush=True
    )

    print("ECG SYNC SUCCESSFUL", flush=True)


@dag(
    dag_id="medipulse_ecg_sync",
    description="Synchronize ECG classification results",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 12, 7, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["MediPulse", "Student4", "ECG"],
)
def medipulse_ecg_sync():

    @task(
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=5)
    )
    def import_ecg():
        sync_ecg()

    import_ecg()


medipulse_ecg_sync()