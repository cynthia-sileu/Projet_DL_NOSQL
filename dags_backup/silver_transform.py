from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3
import pandas as pd
from io import BytesIO

def transform_clients():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    # Récupération du dernier fichier Bronze
    response = s3.list_objects_v2(
        Bucket="datalake-bronze",
        Prefix="postgres/clients/"
    )

    latest = sorted(response["Contents"], key=lambda x: x["LastModified"])[-1]["Key"]

    buffer = BytesIO()
    s3.download_fileobj("datalake-bronze", latest, buffer)
    buffer.seek(0)

    df = pd.read_parquet(buffer)

    # Nettoyage simple
    df.columns = [c.lower() for c in df.columns]

    # Upload Silver
    out = BytesIO()
    df.to_parquet(out, index=False)
    out.seek(0)

    s3.upload_fileobj(
        out,
        "datalake-silver",
        f"clients/clients_clean_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
    )


with DAG(
    dag_id="silver_transform",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False
):

    transform_clients_task = PythonOperator(
        task_id="transform_clients",
        python_callable=transform_clients
    )