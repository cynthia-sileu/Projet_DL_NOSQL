from faker import Faker
import pandas as pd
from sqlalchemy import create_engine
import random

fake = Faker("fr_FR")

engine = create_engine(
    "postgresql+psycopg2://airflow:airflow@localhost:5432/airflow"
)

# Clients
clients = [{
    "id_client": i + 1,
    "nom": fake.name(),
    "email": fake.email(),
    "pays": fake.country(),
    "date_creation": fake.date_between(start_date="-2y", end_date="today")
} for i in range(500)]

pd.DataFrame(clients).to_sql("clients", engine, if_exists="replace", index=False)

# Ventes
ventes = [{
    "id_vente": i + 1,
    "id_client": random.randint(1, 500),
    "quantite": random.randint(1, 10),
    "prix": round(random.uniform(50, 3000), 2),
    "date_vente": fake.date_between(start_date="-1y", end_date="today")
} for i in range(1500)]

pd.DataFrame(ventes).to_sql("ventes", engine, if_exists="replace", index=False)
