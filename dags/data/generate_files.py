import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import os

# Créer le dossier data s'il n'existe pas
os.makedirs("./dags/data", exist_ok=True)

# Données produits au format CSV
products_data = {
    "product_id": [1, 2, 3, 4, 5],
    "product_name": ["Produit A", "Produit B", "Produit C", "Produit D", "Produit E"],
    "price": [10.5, 20.0, 15.75, 8.99, 12.0]
}

products_df = pd.DataFrame(products_data)
products_df.to_csv("./dags/data/produits.csv", index=False)

# Données stocks au format Parquet
stocks_data = {
    "product_id": [1, 2, 3, 4, 5],
    "stock_quantity": [100, 150, 200, 50, 75],
    "warehouse": ["Entrepôt 1", "Entrepôt 2", "Entrepôt 1", "Entrepôt 3", "Entrepôt 2"]
}

stocks_df = pd.DataFrame(stocks_data)

# Sauvegarde en Parquet
stocks_table = pa.Table.from_pandas(stocks_df)
pq.write_table(stocks_table, "./dags/data/stocks.parquet")