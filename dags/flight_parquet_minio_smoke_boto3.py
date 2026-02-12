from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import os
import boto3
from botocore.client import Config
import duckdb

MINIO_ENDPOINT = "http://aaron-optiplex:9200"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

BUCKET = "flight-parquet"
OBJECT_KEY = "flights-1m.parquet"
TMP_PATH = "/tmp/flights-1m.parquet"

def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def verify_object_exists():
    s3 = s3_client()
    s3.head_object(Bucket=BUCKET, Key=OBJECT_KEY)
    print(f"Found s3://{BUCKET}/{OBJECT_KEY}")

def download_and_preview():
    s3 = s3_client()
    s3.download_file(BUCKET, OBJECT_KEY, TMP_PATH)

    size = os.path.getsize(TMP_PATH)
    print(f"Downloaded to {TMP_PATH} ({size} bytes)")

    con = duckdb.connect()
    rows = con.execute(f"SELECT * FROM '{TMP_PATH}' LIMIT 10;").fetchall()
    print("Preview rows (first 10):")
    for r in rows:
        print(r)

    cols = con.execute(f"DESCRIBE SELECT * FROM '{TMP_PATH}';").fetchall()
    print("Columns:")
    for c in cols:
        print(c)

    cnt = con.execute(f"SELECT COUNT(*) FROM '{TMP_PATH}';").fetchone()[0]
    print(f"Row count: {cnt}")

with DAG(
    dag_id="flight_parquet_minio_smoke_boto3",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["minio", "parquet", "boto3"],
) as dag:
    t1 = PythonOperator(task_id="verify_object_exists", python_callable=verify_object_exists)
    t2 = PythonOperator(task_id="download_and_preview", python_callable=download_and_preview)
    t1 >> t2
