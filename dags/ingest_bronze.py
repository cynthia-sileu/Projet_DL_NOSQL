from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3
import pandas as pd
import requests
import json
from io import BytesIO
from airflow.providers.postgres.hooks.postgres import PostgresHook
# -----------------------------
# Fonctions d’ingestion
# -----------------------------

def ingest_postgres_table(table_name):
    

   from airflow.providers.postgres.hooks.postgres import PostgresHook

def ingest_postgres_table(table_name):
    hook = PostgresHook(
        host="postgres",
        port=5432,
        database="airflow",
        user="airflow",
        password="airflow"
    )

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


def ingest_api_ventes():
    response = requests.get("http://api-faker/get")
    data = response.json()

    buffer = BytesIO()
    buffer.write(json.dumps(data).encode("utf-8"))
    buffer.seek(0)

    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    file_name = f"api_ventes_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"

    s3.upload_fileobj(
        buffer,
        "datalake-bronze",
        f"api/ventes/{file_name}"
    )


def ingest_csv_produits():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    with open("/opt/airflow/dags/data/produits.csv", "rb") as f:
        s3.upload_fileobj(
            f,
            "datalake-bronze",
            f"csv/produits/produits_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        )


def ingest_parquet_stocks():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    with open("/opt/airflow/dags/data/stocks.parquet", "rb") as f:
        s3.upload_fileobj(
            f,
            "datalake-bronze",
            f"parquet/stocks/stocks_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
        )


# -----------------------------
# DAG
# -----------------------------

with DAG(
    dag_id="bronze_ingestion",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False
):

    ingest_clients = PythonOperator(
        task_id="ingest_clients",
        python_callable=ingest_postgres_table,
        op_kwargs={"table_name": "clients"}
    )

    ingest_ventes = PythonOperator(
        task_id="ingest_ventes",
        python_callable=ingest_postgres_table,
        op_kwargs={"table_name": "ventes"}
    )

    ingest_api = PythonOperator(
        task_id="ingest_api_ventes",
        python_callable=ingest_api_ventes
    )

    ingest_csv = PythonOperator(
        task_id="ingest_csv_produits",
        python_callable=ingest_csv_produits
    )

    ingest_parquet = PythonOperator(
        task_id="ingest_parquet_stocks",
        python_callable=ingest_parquet_stocks
    )

    ingest_clients >> ingest_ventes >> [ingest_api, ingest_csv, ingest_parquet]