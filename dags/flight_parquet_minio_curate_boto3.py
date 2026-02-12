from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

import os
import shutil
import boto3
from botocore.client import Config
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

MINIO_ENDPOINT = "http://aaron-optiplex:9200"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

BUCKET = "flight-parquet"
IN_KEY = "flights-1m.parquet"

# New output prefix so we don't mix with the old "curated/all/"
OUT_PREFIX = "curated_by_date"

TMP_IN = "/tmp/flights-1m.parquet"
TMP_OUT_DIR = "/tmp/flights_curated_by_date"

def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def download_input():
    s3 = s3_client()
    s3.download_file(BUCKET, IN_KEY, TMP_IN)
    print(f"Downloaded s3://{BUCKET}/{IN_KEY} -> {TMP_IN}")

def curate_partition_local():
    table = pq.read_table(TMP_IN)
    df = table.to_pandas()

    # Ensure FL_DATE is datetime
    df["FL_DATE"] = pd.to_datetime(df["FL_DATE"], errors="coerce")

    # Basic quality guardrails (lightweight)
    if df["FL_DATE"].isna().any():
        raise ValueError("FL_DATE has nulls after parsing; cannot partition by date reliably")

    # Derive partitions
    df["year"] = df["FL_DATE"].dt.year.astype("int32")
    df["month"] = df["FL_DATE"].dt.month.astype("int8")

    # Minimal curation: drop fully-null columns + duplicates
    df = df.dropna(axis=1, how="all").drop_duplicates()

    # Clean output dir
    if os.path.exists(TMP_OUT_DIR):
        shutil.rmtree(TMP_OUT_DIR)
    os.makedirs(TMP_OUT_DIR, exist_ok=True)

    out_table = pa.Table.from_pandas(df)

    # Write partitioned parquet locally (snappy compressed)
    ds.write_dataset(
        out_table,
        base_dir=TMP_OUT_DIR,
        format="parquet",
        partitioning=["year", "month"],
        existing_data_behavior="delete_matching",
        file_options=ds.ParquetFileFormat().make_write_options(compression="snappy"),
    )

    print(f"Wrote local dataset -> {TMP_OUT_DIR} partitioned by year/month")

def upload_partitioned_to_minio():
    s3 = s3_client()
    uploaded = 0

    for root, _, files in os.walk(TMP_OUT_DIR):
        for fname in files:
            if not fname.endswith(".parquet"):
                continue
            full_path = os.path.join(root, fname)
            rel_path = os.path.relpath(full_path, TMP_OUT_DIR).replace("\\", "/")
            key = f"{OUT_PREFIX}/{rel_path}"
            s3.upload_file(full_path, BUCKET, key)
            uploaded += 1

    print(f"Uploaded {uploaded} parquet files to s3://{BUCKET}/{OUT_PREFIX}/")

with DAG(
    dag_id="flight_parquet_minio_curate_boto3",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["minio", "parquet", "partitioning", "boto3"],
) as dag:
    t1 = PythonOperator(task_id="download_input", python_callable=download_input)
    t2 = PythonOperator(task_id="curate_partition_local", python_callable=curate_partition_local)
    t3 = PythonOperator(task_id="upload_partitioned_to_minio", python_callable=upload_partitioned_to_minio)
    t1 >> t2 >> t3
