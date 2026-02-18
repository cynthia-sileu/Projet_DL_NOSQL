# 🚀 Projet Data Lake avec Apache Airflow

Projet de Data Lake moderne utilisant Apache Airflow pour orchestrer l'ingestion de données depuis plusieurs sources (PostgreSQL, API REST, CSV, Parquet) vers un stockage MinIO (S3-compatible).

## 📋 Architecture

Ce projet implémente une architecture de Data Lake avec les couches suivantes :
- **Bronze** : Ingestion brute des données depuis différentes sources
- **Silver** : Transformation et nettoyage des données
- **Gold** : Agrégations et KPIs métier

### Stack Technologique

- **Apache Airflow 2.8.1** : Orchestration des pipelines de données
- **PostgreSQL 13** : Base de données source et métadonnées Airflow
- **MinIO** : Stockage objet S3-compatible (Data Lake)
- **MongoDB 6** : Base de données NoSQL
- **Redis 7** : Cache et broker de messages
- **Docker & Docker Compose** : Conteneurisation

## 🏗️ Structure du Projet

```
projet_DL-NOSQL/
├── dags/                          # DAGs Airflow
│   ├── data/                      # Données sources
│   │   ├── produits.csv
│   │   └── stocks.parquet
│   └── ingest_bronze.py           # DAG d'ingestion Bronze
├── great_expectations/            # Validation de données
│   ├── checkpoints/
│   └── expectations/
├── scripts/                       # Scripts utilitaires
├── docker-compose.yml             # Configuration Docker
├── Dockerfile                     # Image Airflow personnalisée
└── init.sql                       # Initialisation PostgreSQL
```

## 🚀 Démarrage Rapide

### Prérequis

- Docker Desktop installé
- Docker Compose v2+
- 8 GB RAM minimum

### Installation

1. **Cloner le repository**
```bash
git clone https://github.com/<votre-username>/projet_DL-NOSQL.git
cd projet_DL-NOSQL
```

2. **Créer les buckets MinIO nécessaires**
```bash
# Les buckets seront créés automatiquement par les DAGs
# Bucket principal : datalake-bronze
```

3. **Démarrer les services**
```bash
docker-compose up -d
```

4. **Initialiser la base de données PostgreSQL**
```bash
docker exec -i postgres psql -U airflow -d airflow < init.sql
```

### Accès aux Services

| Service | URL | Identifiants |
|---------|-----|--------------|
| **Airflow UI** | http://localhost:8081 | admin / admin |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin |
| **PostgreSQL** | localhost:5432 | airflow / airflow |
| **MongoDB** | localhost:27017 | - |
| **Redis** | localhost:6379 | - |

## 📊 DAGs Disponibles

### `bronze_ingestion`
Ingestion quotidienne des données brutes depuis :
- **PostgreSQL** : Tables `clients` et `ventes`
- **API REST** : Données de ventes via API faker
- **CSV** : Fichier produits
- **Parquet** : Fichier stocks

**Planification** : Quotidien (`@daily`)

## 🔧 Configuration

### Variables d'Environnement

Les principales variables sont configurées dans `docker-compose.yml` :

```yaml
# MinIO / S3
AWS_ACCESS_KEY_ID: minioadmin
AWS_SECRET_ACCESS_KEY: minioadmin
AWS_DEFAULT_REGION: us-east-1

# PostgreSQL
POSTGRES_USER: airflow
POSTGRES_PASSWORD: airflow
POSTGRES_DB: airflow
```

### Dépendances Python

Les packages installés dans l'image Airflow :
- pandas
- boto3
- pyarrow
- great_expectations
- apache-airflow-providers-postgres
- faker

## 📦 Volumes Docker

Les données persistantes sont stockées dans :
- `postgres-data` : Données PostgreSQL
- `minio-data` : Objets MinIO
- `mongo-data` : Données MongoDB
- `./dags` : DAGs Airflow
- `./logs` : Logs Airflow

## 🛠️ Développement

### Ajouter un nouveau DAG

1. Créer un fichier Python dans `./dags/`
2. Le DAG sera automatiquement détecté par Airflow
3. Rafraîchir l'interface Airflow

### Modifier les données sources

- **CSV** : Éditer `dags/data/produits.csv`
- **Parquet** : Régénérer avec `generate_paquet.py`
- **PostgreSQL** : Modifier `init.sql`

## 🧪 Tests et Validation

Le projet utilise Great Expectations pour la validation des données :
- `clients_suite.json` : Validation des données clients
- `ventes_suite.json` : Validation des données ventes

## 📝 Logs

Les logs Airflow sont disponibles dans :
- `./logs/` : Logs locaux
- Interface Airflow : Logs par tâche et exécution

## 🐛 Dépannage

### Les services ne démarrent pas
```bash
docker-compose down -v
docker-compose up -d --build
```

### Airflow ne détecte pas les DAGs
```bash
docker-compose restart airflow-scheduler
```

### Erreur de connexion MinIO
Vérifier que le bucket existe dans la console MinIO (http://localhost:9001)

## 📄 Licence

Ce projet est à usage éducatif.

## 👥 Auteur

Projet Data Lake - Formation Data Engineering

---

**Note** : Ce projet est conçu pour l'apprentissage et le développement local. Pour une utilisation en production, des configurations de sécurité supplémentaires sont nécessaires.
