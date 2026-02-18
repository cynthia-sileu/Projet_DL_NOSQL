from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3
import pandas as pd
import great_expectations as ge
from io import BytesIO

def validate_clients():
    # Connexion MinIO
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    # Récupération du dernier fichier clients
    objects = s3.list_objects_v2(
        Bucket="datalake-bronze",
        Prefix="postgres/clients/"
    )["Contents"]

    latest = sorted(objects, key=lambda x: x["LastModified"])[-1]["Key"]

    buffer = BytesIO()
    s3.download_fileobj("datalake-bronze", latest, buffer)
    buffer.seek(0)

    df = pd.read_parquet(buffer)
    ge_df = ge.from_pandas(df)

    # Charger les règles
    suite = ge.core.ExpectationSuite(
        expectation_suite_name="clients_suite"
    )
    suite.add_expectation(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "id_client"}
    )
    suite.add_expectation(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "email"}
    )

    # Validation
    result = ge_df.validate(expectation_suite=suite)

    if not result.success:
        raise ValueError("Validation des clients échouée")

    print("Validation OK")


with DAG(
    dag_id="validate_bronze_data",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False
):

    validate_clients_task = PythonOperator(
        task_id="validate_clients",
        python_callable=validate_clients
    )