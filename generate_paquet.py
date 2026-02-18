import pandas as pd

df = pd.DataFrame([
    {"produit_id": 1, "quantite": 50, "entrepot": "Paris"},
    {"produit_id": 2, "quantite": 200, "entrepot": "Lyon"},
    {"produit_id": 3, "quantite": 120, "entrepot": "Marseille"},
    {"produit_id": 4, "quantite": 80, "entrepot": "Toulouse"},
])

df.to_parquet("stocks.parquet", index=False)