from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3
import pandas as pd
from io import BytesIO

from great_expectations.validator.validator import Validator
from great_expectations.core.expectation_suite import ExpectationSuite


def validate_clients():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

    # Récupération du dernier fichier
    response = s3.list_objects_v2(
        Bucket="datalake-bronze",
        Prefix="postgres/clients/"
    )

    latest = sorted(response["Contents"], key=lambda x: x["LastModified"])[-1]["Key"]

    buffer = BytesIO()
    s3.download_fileobj("datalake-bronze", latest, buffer)
    buffer.seek(0)

    df = pd.read_parquet(buffer)

    # Nouvelle API Great Expectations
    suite = ExpectationSuite(expectation_suite_name="clients_suite")
    validator = Validator(execution_engine=None, data=df, expectation_suite=suite)

    validator.expect_column_values_to_not_be_null("id_client")
    validator.expect_column_values_to_not_be_null("email")
    validator.expect_column_values_to_be_unique("id_client")

    result = validator.validate()

    if not result.success:
        raise ValueError("Validation clients échouée")