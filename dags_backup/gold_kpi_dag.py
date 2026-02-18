from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import boto3
import io

# -----------------------------
# CONFIG MINIO
# -----------------------------
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

SILVER_BUCKET = "datalake-silver"
GOLD_BUCKET = "datalake-gold"

# -----------------------------
# 1. LECTURE DES DONNÉES SILVER
# -----------------------------
def load_silver_data(**context):
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    # Exemple : fichier silver ventes
    key = "sales/sales.parquet"

    obj = s3.get_object(Bucket=SILVER_BUCKET, Key=key)
    df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

    context["ti"].xcom_push(key="silver_df", value=df.to_json())

# -----------------------------
# 2. CALCUL DES KPI
# -----------------------------
def compute_kpi(**context):
    df_json = context["ti"].xcom_pull(key="silver_df")
    df = pd.read_json(df_json)

    # KPI 1 : total des ventes par jour
    kpi_sales = df.groupby("date")["montant"].sum().reset_index()
    kpi_sales.rename(columns={"montant": "total_ventes"}, inplace=True)

    # KPI 2 : nombre de commandes par jour
    kpi_orders = df.groupby("date")["id_commande"].count().reset_index()
    kpi_orders.rename(columns={"id_commande": "nb_commandes"}, inplace=True)

    # KPI 3 : panier moyen
    kpi_avg = pd.merge(kpi_sales, kpi_orders, on="date")
    kpi_avg["panier_moyen"] = kpi_avg["total_ventes"] / kpi_avg["nb_commandes"]

    # On combine tout dans un seul dataframe
    kpi_final = kpi_avg

    context["ti"].xcom_push(key="kpi_df", value=kpi_final.to_json())

# -----------------------------
# 3. SAUVEGARDE DANS MINIO GOLD
# -----------------------------
def save_to_gold(**context):
    df_json = context["ti"].xcom_pull(key="kpi_df")
    df = pd.read_json(df_json)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    s3.put_object(
        Bucket=GOLD_BUCKET,
        Key="kpi/kpi_ventes.parquet",
        Body=buffer.getvalue(),
    )

# -----------------------------
# DAG
# -----------------------------
with DAG(
    "gold_kpi_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    load_silver = PythonOperator(
        task_id="load_silver_data",
        python_callable=load_silver_data,
    )

    compute = PythonOperator(
        task_id="compute_kpi",
        python_callable=compute_kpi,
    )

    save_gold = PythonOperator(
        task_id="save_to_gold",
        python_callable=save_to_gold,
    )

    load_silver >> compute >> save_gold