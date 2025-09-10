import os
import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import storage

# -----------------------------
# Variables
# -----------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
BUCKET = os.environ.get("GCP_GCS_BUCKET")
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", "/opt/airflow")
BIGQUERY_DATASET = os.environ.get("BIGQUERY_DATASET", "divvy_trips_data")

dataset_zip = "202101-divvy-tripdata.zip"
csv_file = "202101-divvy-tripdata.csv"
dataset_url = f"https://divvy-tripdata.s3.amazonaws.com/{dataset_zip}"
parquet_file = csv_file.replace('.csv', '.parquet')

# -----------------------------
# Helper functions
# -----------------------------
def format_to_parquet(src_file):
    if not src_file.endswith('.csv'):
        logging.error("Can only accept CSV files")
        return
    df = pd.read_csv(src_file)
    # Transform some columns
    df.started_at = pd.to_datetime(df.started_at)
    df.ended_at = pd.to_datetime(df.ended_at)
    df.start_station_id = df.start_station_id.astype(str)
    df.end_station_id = df.end_station_id.astype(str)

    table = pa.Table.from_pandas(df)
    pq.write_table(table, src_file.replace('.csv', '.parquet'))
    logging.info(f"Parquet file created: {src_file.replace('.csv', '.parquet')}")

def upload_to_gcs(bucket, object_name, local_file):
    storage.blob._MAX_MULTIPART_SIZE = 5 * 1024 * 1024
    storage.blob._DEFAULT_CHUNKSIZE = 5 * 1024 * 1024

    client = storage.Client()
    bucket_obj = client.bucket(bucket)
    blob = bucket_obj.blob(object_name)
    blob.upload_from_filename(local_file)
    logging.info(f"Uploaded {local_file} to gs://{bucket}/{object_name}")

# -----------------------------
# DAG
# -----------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "start_date": datetime(2025, 9, 8),  # mete dat aktyèl pou evite catchup depi 2021
}

with DAG(
    dag_id="data_ingestion_gcs_dag_2021",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=['dtc-de'],
) as dag:

    # 1️⃣ Download ZIP
    download_dataset_task = BashOperator(
        task_id="download_dataset_task",
        bash_command=f"curl -sSL {dataset_url} -o {AIRFLOW_HOME}/{dataset_zip}"
    )

    # 2️⃣ Unzip
    unzip_data_file = BashOperator(
        task_id="unzip_data_file",
        bash_command=f"unzip -o {AIRFLOW_HOME}/{dataset_zip} -d {AIRFLOW_HOME}"
    )

    # 3️⃣ Transform CSV → Parquet
    format_to_parquet_task = PythonOperator(
        task_id="format_to_parquet_task",
        python_callable=format_to_parquet,
        op_kwargs={"src_file": f"{AIRFLOW_HOME}/{csv_file}"},
    )

    # 4️⃣ Upload Parquet to GCS
    local_to_gcs_task = PythonOperator(
        task_id="local_to_gcs_task",
        python_callable=upload_to_gcs,
        op_kwargs={
            "bucket": BUCKET,
            "object_name": f"raw/{parquet_file}",
            "local_file": f"{AIRFLOW_HOME}/{parquet_file}",
        },
    )

    # -----------------------------
    # Task dependencies
    # -----------------------------
    download_dataset_task >> unzip_data_file >> format_to_parquet_task >> local_to_gcs_task
