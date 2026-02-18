FROM apache/airflow:2.8.1

USER airflow

RUN pip install --user --no-cache-dir \
    pandas \
    boto3 \
    pyarrow \
    great_expectations \
    apache-airflow-providers-postgres \
    faker
