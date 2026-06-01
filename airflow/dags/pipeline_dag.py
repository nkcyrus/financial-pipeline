from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import psycopg2
import json

# ── Configuration ────────────────────────────────────────────────────────────
default_args = {
    'owner': 'pipeline',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

# ── Fonctions des tâches ─────────────────────────────────────────────────────

def check_kafka_health():
    """Vérifie que Kafka est accessible."""
    from kafka import KafkaAdminClient
    try:
        admin = KafkaAdminClient(bootstrap_servers=['kafka:9092'])
        topics = admin.list_topics()
        assert 'transactions' in topics, "Topic 'transactions' manquant !"
        admin.close()
        print(f"Kafka OK — topics : {topics}")
    except Exception as e:
        raise Exception(f"Kafka inaccessible : {e}")

def check_postgres_health():
    """Vérifie que PostgreSQL est accessible."""
    try:
        conn = psycopg2.connect(
            host="postgres",
            database="transactions_db",
            user="pipeline",
            password="pipeline123"
        )
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM transactions_raw;")
        count = cursor.fetchone()[0]
        print(f"PostgreSQL OK — {count} transactions stockées")
        conn.close()
    except Exception as e:
        raise Exception(f"PostgreSQL inaccessible : {e}")

def check_pipeline_metrics():
    """Vérifie les métriques du pipeline et alerte si anomalie."""
    try:
        conn = psycopg2.connect(
            host="postgres",
            database="transactions_db",
            user="pipeline",
            password="pipeline123"
        )
        cursor = conn.cursor()

        # Vérifier le taux de fraude sur le dernier batch
        cursor.execute("""
            SELECT fraud_rate, total_transactions, window_start
            FROM transactions_aggregated
            ORDER BY window_start DESC
            LIMIT 1;
        """)
        row = cursor.fetchone()

        if row:
            fraud_rate, total_tx, window_start = row
            print(f"Dernier batch : {total_tx} transactions | Taux fraude : {fraud_rate*100:.1f}%")

            # Alerte si taux de fraude > 20%
            if fraud_rate > 0.20:
                raise Exception(f"ALERTE : Taux de fraude anormal : {fraud_rate*100:.1f}%")

            # Alerte si plus aucune transaction depuis 5 minutes
            from datetime import timezone
            now = datetime.now()
            diff = now - window_start.replace(tzinfo=None)
            if diff.total_seconds() > 600:
                raise Exception(f"ALERTE : Pas de données depuis {diff.total_seconds():.0f} secondes !")
        else:
            print("Aucune donnée dans transactions_aggregated")

        conn.close()
    except Exception as e:
        raise Exception(f"Erreur monitoring : {e}")

def generate_daily_report():
    """Génère un rapport quotidien des transactions."""
    try:
        conn = psycopg2.connect(
            host="postgres",
            database="transactions_db",
            user="pipeline",
            password="pipeline123"
        )
        cursor = conn.cursor()

        cursor.execute("""
            SELECT
                COUNT(*) as total_transactions,
                SUM(amount) as total_amount,
                AVG(amount) as avg_amount,
                SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as total_frauds,
                ROUND(AVG(CASE WHEN is_fraud THEN 1.0 ELSE 0.0 END) * 100, 2) as fraud_rate_pct
            FROM transactions_raw
            WHERE created_at >= NOW() - INTERVAL '24 hours';
        """)

        row = cursor.fetchone()
        if row:
            report = {
                "total_transactions": row[0],
                "total_amount": float(row[1] or 0),
                "avg_amount": float(row[2] or 0),
                "total_frauds": row[3],
                "fraud_rate_pct": float(row[4] or 0)
            }
            print("=== RAPPORT QUOTIDIEN ===")
            for key, val in report.items():
                print(f"{key}: {val}")

        conn.close()
    except Exception as e:
        raise Exception(f"Erreur rapport : {e}")

# ── DAG ──────────────────────────────────────────────────────────────────────
with DAG(
    'financial_pipeline',
    default_args=default_args,
    description='Pipeline de monitoring des transactions financières',
    schedule_interval=timedelta(minutes=5),
    start_date=days_ago(1),
    catchup=False,
    tags=['financial', 'pipeline', 'monitoring'],
) as dag:

    # Tâche 1 : Vérifier Kafka
    t1_check_kafka = PythonOperator(
        task_id='check_kafka_health',
        python_callable=check_kafka_health,
    )

    # Tâche 2 : Vérifier PostgreSQL
    t2_check_postgres = PythonOperator(
        task_id='check_postgres_health',
        python_callable=check_postgres_health,
    )

    # Tâche 3 : Vérifier les métriques
    t3_check_metrics = PythonOperator(
        task_id='check_pipeline_metrics',
        python_callable=check_pipeline_metrics,
    )

    # Tâche 4 : Rapport quotidien
    t4_daily_report = PythonOperator(
        task_id='generate_daily_report',
        python_callable=generate_daily_report,
    )

    # Ordre d'exécution
    t1_check_kafka >> t2_check_postgres >> t3_check_metrics >> t4_daily_report