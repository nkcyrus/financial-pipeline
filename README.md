# 🔄 Financial Transactions Pipeline

Pipeline de données en temps réel pour le monitoring de transactions financières, avec alerte immédiate sur les transactions frauduleuses. Construit avec Apache Kafka, PySpark Structured Streaming, Airflow, PostgreSQL et Metabase, le tout orchestré avec Docker Compose.

> **Données** : les transactions sont **simulées** par un producteur Python (Faker). 5 % d'entre elles sont générées comme frauduleuses (montants élevés, heures de nuit) et portent le label `is_fraud`. Le pipeline isole ces transactions dans chaque micro-batch, déclenche une alerte et suit le taux de fraude dans le temps.

## 🌐 Architecture

```
Producer Python → Kafka → PySpark (micro-batches 30s) → PostgreSQL → Metabase
                                                                    ↑
                                                        Airflow (monitoring 5min)
```

## 📊 Résultats

- Pipeline traitant **2 transactions/seconde** en temps réel
- Alerte immédiate dans chaque micro-batch PySpark dès qu'une transaction frauduleuse arrive
- Alerte Airflow si le taux de fraude dépasse 20 %
- Dashboard Metabase mis à jour toutes les 30 secondes
- DAG Airflow avec 4 tâches de monitoring et alerting

## 🛠️ Stack technique

- **Messaging** : Apache Kafka 2.8
- **Traitement** : Apache Spark 3.5 (PySpark)
- **Orchestration** : Apache Airflow 2.8
- **Stockage** : PostgreSQL 16
- **Visualisation** : Metabase v0.48
- **Infra** : Docker Compose

## 🚀 Lancer le projet

### Prérequis
- Docker Desktop installé et démarré

### Démarrage

```bash
# Cloner le repo
git clone https://github.com/nkcyrus/financial-pipeline
cd financial-pipeline

# Lancer toute l'infrastructure
docker-compose up -d

# Créer la base Metabase (première fois uniquement)
docker exec -it postgres psql -U pipeline -d transactions_db -c "CREATE DATABASE metabase_db;"

# Lancer le producteur Kafka
python src/producer/producer.py

# Lancer le job PySpark (dans un nouveau terminal)
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \
  --conf "spark.jars.ivy=/tmp/.ivy2" \
  /opt/spark/work-dir/transform.py
```

### Accès aux interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| Spark Master | http://localhost:8080 | - |
| Airflow | http://localhost:8081 | admin / admin |
| Metabase | http://localhost:3000 | À configurer |

## 📁 Structure

```
financial-pipeline/
├── src/
│   ├── producer/        # Générateur de transactions Kafka
│   ├── consumer/        # Consumer de debug
│   └── transformations/ # Job PySpark Streaming
├── airflow/
│   └── dags/            # DAG de monitoring Airflow
├── docker/              # Configuration Docker
└── data/                # Données locales (non versionnées)
```

## 📈 Dashboard Metabase

<!-- Ajoute ici une capture : ![Dashboard Metabase](docs/dashboard.png) -->

Le dashboard inclut :
- **Volume de transactions** par batch (courbe temporelle)
- **Montant total** par batch (courbe)
- **Taux de fraude** par batch (camembert)
- **Total fraudes détectées** (numérique)
- **Transactions par type** (histogramme)

## ⚙️ DAG Airflow

Le DAG `financial_pipeline` s'exécute toutes les 5 minutes et :
1. Vérifie la santé de Kafka
2. Vérifie la santé de PostgreSQL
3. Contrôle les métriques du pipeline (alerte si taux de fraude > 20%)
4. Génère un rapport des dernières 24h

## 🔐 Note sur la configuration

Les identifiants présents dans `docker-compose.yml` et le code (`pipeline123`, `admin/admin`) sont des valeurs de **développement local** uniquement. Pour un déploiement réel, ils doivent être passés par variables d'environnement (fichier `.env`, non versionné).

## 🧭 Pistes d'amélioration

- Remplacer le label simulé par une vraie détection (règles métier puis modèle de machine learning entraîné sur les transactions)
- Externaliser les identifiants dans un fichier `.env`
- Ajouter des tests unitaires sur les transformations PySpark
