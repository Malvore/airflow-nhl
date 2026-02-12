from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

import os
import boto3
from botocore.client import Config
import pyarrow.parquet as pq
import psycopg2

MINIO_ENDPOINT = "http://aaron-optiplex:9200"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET = "flight-parquet"

# Validate a single known partition (you can expand later)
OBJECT_KEY = "curated_by_date/2006/1/part-0.parquet"
TMP_PATH = "/tmp/flight_partition.parquet"

def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def dq_check_and_insert():
    # Postgres creds: same sourcing pattern as your NHL DAG
    pg_host = os.environ["TARGET_POSTGRES_HOST"]
    pg_port = int(os.environ.get("TARGET_POSTGRES_PORT", "5432"))
    pg_user = os.environ["TARGET_POSTGRES_USER"]
    pg_password = os.environ["TARGET_POSTGRES_PASSWORD"]
    pg_db = os.environ["TARGET_POSTGRES_DATABASE"]

    # Download parquet partition from MinIO
    s3 = s3_client()
    s3.download_file(MINIO_BUCKET, OBJECT_KEY, TMP_PATH)

    table = pq.read_table(TMP_PATH)
    df = table.to_pandas()

    row_count = int(len(df))
    null_fl_date = int(df["FL_DATE"].isna().sum()) if "FL_DATE" in df.columns else row_count
    bad_air_time = int((df["AIR_TIME"] <= 0).sum()) if "AIR_TIME" in df.columns else row_count
    bad_distance = int((df["DISTANCE"] <= 0).sum()) if "DISTANCE" in df.columns else row_count

    notes = "Airflow PythonOperator DQ; MinIO parquet partition -> Postgres"

    conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_user,
        password=pg_password,
        connect_timeout=10,
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""
            CREATE SCHEMA IF NOT EXISTS dq;
            CREATE TABLE IF NOT EXISTS dq.flight_parquet_checks (
              run_ts        timestamptz NOT NULL DEFAULT now(),
              dataset       text        NOT NULL,
              object_key    text        NOT NULL,
              row_count     bigint      NOT NULL,
              null_fl_date  bigint      NOT NULL,
              bad_air_time  bigint      NOT NULL,
              bad_distance  bigint      NOT NULL,
              notes         text
            );
        """)
        cur.execute(
            """
            INSERT INTO dq.flight_parquet_checks
              (dataset, object_key, row_count, null_fl_date, bad_air_time, bad_distance, notes)
            VALUES
              (%s, %s, %s, %s, %s, %s, %s)
            """,
            ("flight-parquet/curated_by_date", OBJECT_KEY, row_count, null_fl_date, bad_air_time, bad_distance, notes),
        )
    conn.close()

    print("Inserted DQ result for:", OBJECT_KEY)
    print("row_count:", row_count, "null_fl_date:", null_fl_date, "bad_air_time:", bad_air_time, "bad_distance:", bad_distance)

with DAG(
    dag_id="flight_parquet_dq_daily_nodocker",
    start_date=datetime(2026, 2, 11),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["dq", "postgres", "minio", "parquet"],
) as dag:
    PythonOperator(
        task_id="dq_check_and_insert",
        python_callable=dq_check_and_insert,
    )
