from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import boto3
from io import BytesIO

def extract_table_to_minio(table_name):
    hook = PostgresHook(postgres_conn_id="postgres_default")
    df = hook.get_pandas_df(f"SELECT * FROM {table_name}")

    buffer = BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    file_name = f"{table_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"

    s3.upload_fileobj(
        buffer,
        "datalake-bronze",
        f"postgres/{table_name}/{file_name}"
    )

with DAG(
    dag_id="ingest_postgres_to_minio",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
):

    ingest_clients = PythonOperator(
        task_id="ingest_clients",
        python_callable=extract_table_to_minio,
        op_kwargs={"table_name": "clients"}
    )

    ingest_ventes = PythonOperator(
        task_id="ingest_ventes",
        python_callable=extract_table_to_minio,
        op_kwargs={"table_name": "ventes"}
    )

    ingest_clients >> ingest_ventes