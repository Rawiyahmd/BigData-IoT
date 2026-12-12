import io
import json
import os
import re
from collections import Counter
from contextlib import closing
from datetime import timedelta
from urllib.parse import unquote, urlsplit

import boto3
import pendulum
import psycopg2
import pyarrow.parquet as pq
from airflow.sdk import dag, task
from botocore.config import Config
from psycopg2 import sql
from psycopg2.extras import execute_values

ML_COLUMNS = (
    'record_id', 'patient_id', 'heart_rate', 'pulse_rate',
    'respiratory_rate', 'spo2', 'cluster', 'anomaly_score',
    'is_statistical_outlier', 'analysis_context',
)
ALERT_COLUMNS = (
    'record_id', 'patient_id', 'heart_rate', 'pulse_rate',
    'respiratory_rate', 'spo2', 'time_seconds', 'event_time',
    'source', 'alert_type', 'alert_timestamp', 'alert_context',
)
EVAL_COLUMNS = (
    'model', 'k', 'total_records', 'silhouette_score', 'distance_threshold',
    'outlier_count', 'analysis_context', 'evaluation_timestamp',
)
CLUSTER_COLUMNS = (
    'cluster', 'record_count', 'avg_heart_rate', 'avg_pulse_rate',
    'avg_respiratory_rate', 'avg_spo2', 'avg_anomaly_score', 'outlier_count',
)
STREAM_COLUMNS = (
    'window_start', 'window_end', 'patient_id', 'total_measurements',
    'avg_heart_rate', 'avg_pulse_rate', 'avg_respiratory_rate', 'avg_spo2',
)


def list_keys(s3, bucket, prefix):
    paginator = s3.get_paginator('list_objects_v2')
    return sorted(obj['Key'] for page in paginator.paginate(
        Bucket=bucket, Prefix=prefix
    ) for obj in page.get('Contents', []))


def read_bytes(s3, bucket, key):
    with closing(s3.get_object(Bucket=bucket, Key=key)['Body']) as body:
        return body.read()


def read_rows(s3, bucket, keys, columns):
    for key in keys:
        file = pq.ParquetFile(io.BytesIO(read_bytes(s3, bucket, key)))
        for batch in file.iter_batches(columns=list(columns), batch_size=1000):
            for row in batch.to_pylist():
                yield tuple(row[c] for c in columns)


def committed_stream_keys(s3, bucket, prefix):
    # Only consume files committed by Spark's file sink.
    metadata = prefix + '_spark_metadata/'
    logs = {}
    compact = set()
    for key in list_keys(s3, bucket, metadata):
        match = re.fullmatch(r'(\d+)(\.compact)?', key[len(metadata):])
        if match:
            n = int(match[1])
            if match[2]:
                compact.add(n)
                logs[n] = key
            elif n not in compact:
                logs[n] = key
    if not logs:
        # A missing/empty prefix is normal before its first streaming run.
        if not [k for k in list_keys(s3, bucket, prefix) if not k.endswith('/')]:
            print(f'Waiting for committed files in {prefix}')
            return []
        raise RuntimeError(f'No committed Spark metadata found in {prefix}')
    start = max(compact) if compact else 0
    end = max(logs)
    active = set()
    for n in range(start, end + 1):
        if n not in logs:
            raise RuntimeError(f'Missing Spark metadata batch {n} in {prefix}; retry later')
        lines = read_bytes(s3, bucket, logs[n]).decode('utf-8').splitlines()
        if not lines or lines[0].strip() != 'v1':
            raise RuntimeError('Unsupported Spark metadata format')
        for line in lines[1:]:
            if not line.strip():
                continue
            entry = json.loads(line)
            uri = urlsplit(entry['path'])
            key = unquote(uri.path).lstrip('/')
            if (uri.scheme not in ('s3a', 's3', 's3n') or uri.netloc != bucket
                    or not key.startswith(prefix) or not key.endswith('.parquet')):
                raise RuntimeError('Unexpected path in Spark metadata')
            if entry['action'] == 'add':
                active.add(key)
            elif entry['action'] == 'delete':
                active.discard(key)
            else:
                raise RuntimeError('Unknown Spark metadata action')
    return sorted(active)


def marker_version(s3, bucket, prefix):
    obj = s3.head_object(Bucket=bucket, Key=prefix + '_SUCCESS')
    return (obj['ETag'], obj['LastModified'], obj.get('VersionId'))


def batch_rows(s3, bucket, prefix, columns):
    keys = [k for k in list_keys(s3, bucket, prefix)
            if k.endswith('.parquet') and '/_temporary/' not in k]
    if not keys:
        raise RuntimeError(f'No Parquet files found in {prefix}')
    return list(read_rows(s3, bucket, keys, columns))


def unique_rows(rows, columns, key_columns):
    indexes = [columns.index(k) for k in key_columns]
    result = {}
    for row in rows:
        key = tuple(row[i] for i in indexes)
        if any(v is None for v in key):
            raise ValueError(f'Missing key field: {key_columns}')
        if key in result and result[key] != row:
            raise ValueError(f'Conflicting duplicate: {key_columns}')
        result[key] = row
    return list(result.values())


def upsert(cur, table, columns, key_columns, rows, newest_column=None):
    if not rows:
        return
    updates = [c for c in columns if c not in key_columns]
    query = sql.SQL('INSERT INTO {} ({}) VALUES %s ON CONFLICT ({}) DO UPDATE SET {}').format(
        sql.Identifier(table),
        sql.SQL(', ').join(map(sql.Identifier, columns)),
        sql.SQL(', ').join(map(sql.Identifier, key_columns)),
        sql.SQL(', ').join(sql.SQL('{} = EXCLUDED.{}').format(
            sql.Identifier(c), sql.Identifier(c)) for c in updates),
    )
    if newest_column:
        query += sql.SQL(' WHERE EXCLUDED.{} >= {}.{}').format(
            sql.Identifier(newest_column), sql.Identifier(table), sql.Identifier(newest_column))
    execute_values(cur, query.as_string(cur), rows, page_size=1000)


def validate_ml(ml_rows, eval_rows, cluster_rows):
    if not ml_rows or any(r[0] is None or r[1] is None or r[6] is None for r in ml_rows):
        raise ValueError('Empty ML snapshot or missing required ML fields')
    if len({r[0] for r in ml_rows}) != len(ml_rows):
        raise ValueError('Duplicate record_id in ML snapshot')
    if len(eval_rows) != 1 or any(eval_rows[0][i] is None for i in (0, 1, 2, 5, 7)):
        raise ValueError('Expected one complete ML evaluation row')
    ev = eval_rows[0]
    counts = Counter(r[6] for r in ml_rows)
    outliers = sum(r[8] is True for r in ml_rows)
    if ev[2] != len(ml_rows) or ev[5] != outliers:
        raise RuntimeError('ML evaluation and predictions disagree; retry after publication')
    if any(r[0] is None or r[1] is None for r in cluster_rows):
        raise ValueError('Missing cluster fields')
    if len({r[0] for r in cluster_rows}) != len(cluster_rows):
        raise ValueError('Duplicate cluster in ML statistics')
    if {r[0]: r[1] for r in cluster_rows} != dict(counts):
        raise RuntimeError('ML cluster statistics and predictions disagree; retry after publication')
    if any(r[7] is None for r in cluster_rows) or sum(r[7] for r in cluster_rows) != outliers:
        raise RuntimeError('ML cluster outlier totals disagree')


def sync_gold():
    s3 = boto3.client(
        's3', endpoint_url=os.environ['S3_ENDPOINT'],
        aws_access_key_id=os.environ['S3_ACCESS_KEY'],
        aws_secret_access_key=os.environ['S3_SECRET_KEY'],
        region_name=os.environ['S3_REGION'],
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'},
                      connect_timeout=10, read_timeout=60, retries={'max_attempts': 3}),
    )
    bucket = os.environ['S3_BUCKET']
    ml_prefix = os.getenv('S3_ML_PREFIX', 'medical_ml_predictions').strip('/') + '/'
    alert_prefix = os.getenv('S3_ALERT_PREFIX', 'medical_alerts_v2').strip('/') + '/'
    eval_prefix = os.getenv('S3_ML_EVAL_PREFIX', 'medical_ml_evaluation').strip('/') + '/'
    cluster_prefix = os.getenv('S3_ML_CLUSTER_PREFIX', 'medical_ml_cluster_stats').strip('/') + '/'
    stream_prefix = os.getenv('S3_STREAM_PREFIX', 'medical_streaming_metrics_v2').strip('/') + '/'
    try:
        # Batch exports must be complete. Coordinate pauses during ML rewrites.
        prefixes = (ml_prefix, eval_prefix, cluster_prefix)
        before = {p: marker_version(s3, bucket, p) for p in prefixes}
        ml_rows = batch_rows(s3, bucket, ml_prefix, ML_COLUMNS)
        eval_rows = batch_rows(s3, bucket, eval_prefix, EVAL_COLUMNS)
        cluster_rows = batch_rows(s3, bucket, cluster_prefix, CLUSTER_COLUMNS)
        after = {p: marker_version(s3, bucket, p) for p in prefixes}
        if before != after:
            raise RuntimeError('ML snapshot changed during read; retry later')
        validate_ml(ml_rows, eval_rows, cluster_rows)

        alerts = {}
        for row in read_rows(s3, bucket, committed_stream_keys(s3, bucket, alert_prefix), ALERT_COLUMNS):
            if any(row[i] is None for i in (0, 1, 9, 10)):
                raise ValueError('Missing required alert fields')
            key = (row[0], row[9])
            if key not in alerts or row[10] >= alerts[key][10]:
                alerts[key] = row
        alert_rows = list(alerts.values())
        stream_rows = unique_rows(
            read_rows(s3, bucket, committed_stream_keys(s3, bucket, stream_prefix), STREAM_COLUMNS),
            STREAM_COLUMNS, ('patient_id', 'window_start', 'window_end'),
        )
        for row in stream_rows:
            if row[1] <= row[0] or row[3] is None or row[3] <= 0:
                raise ValueError('Invalid streaming window or measurement count')
    finally:
        s3.close()

    # Atomic transaction: no deletion or truncation of existing rows.
    with closing(psycopg2.connect(
        host='postgres', port=5432, dbname='medipulse', user='airflow',
        password=os.environ['POSTGRES_PASSWORD'], connect_timeout=10,
    )) as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL TIME ZONE 'UTC'")
                upsert(cur, 'remote_ml_predictions', ML_COLUMNS, ('record_id',), ml_rows)
                upsert(cur, 'medical_alerts', ALERT_COLUMNS, ('record_id', 'alert_type'),
                       alert_rows, newest_column='alert_timestamp')
                upsert(cur, 'medical_ml_evaluation', EVAL_COLUMNS, ('model', 'k'),
                       eval_rows, newest_column='evaluation_timestamp')
                upsert(cur, 'medical_ml_cluster_stats', CLUSTER_COLUMNS, ('cluster',), cluster_rows)
                upsert(cur, 'medical_streaming_metrics', STREAM_COLUMNS,
                       ('patient_id', 'window_start', 'window_end'), stream_rows)
    print(f'ML predictions synchronized: {len(ml_rows)}')
    print(f'Medical alerts synchronized: {len(alert_rows)}')
    print(f'ML evaluation rows synchronized: {len(eval_rows)}')
    print(f'ML cluster statistics synchronized: {len(cluster_rows)}')
    print(f'Streaming windows synchronized: {len(stream_rows)}')
    print('GOLD SYNC SUCCESSFUL', flush=True)


@dag(
    dag_id='medipulse_gold_sync',
    description='Synchronize remote Gold predictions, alerts, ML evaluation and streaming metrics',
    schedule='*/1 * * * *',
    start_date=pendulum.datetime(2026, 12, 7, tz='UTC'),
    catchup=False,
    max_active_runs=1,
    tags=['MediPulse', 'Student4', 'Gold'],
)
def medipulse_gold_sync():
    @task(retries=1, retry_delay=timedelta(seconds=30), execution_timeout=timedelta(minutes=5))
    def import_gold():
        sync_gold()

    import_gold()


medipulse_gold_sync()
