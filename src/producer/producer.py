import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

# Connexion au broker Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9093'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TRANSACTION_TYPES = ['purchase', 'transfer', 'withdrawal', 'deposit', 'refund']
CURRENCIES = ['GBP', 'EUR', 'USD']

def generate_transaction():
    """Génère une transaction financière fictive."""
    # 5% de transactions frauduleuses
    is_fraud = random.random() < 0.05

    if is_fraud:
        # Les transactions frauduleuses ont tendance à être
        # des montants élevés à des heures inhabituelles
        amount = round(random.uniform(500, 10000), 2)
        hour = random.choice([1, 2, 3, 4])  # heures de nuit
    else:
        amount = round(random.uniform(1, 500), 2)
        hour = random.randint(8, 22)  # heures normales

    return {
        "transaction_id": fake.uuid4(),
        "timestamp": datetime.now().isoformat(),
        "amount": amount,
        "currency": random.choice(CURRENCIES),
        "transaction_type": random.choice(TRANSACTION_TYPES),
        "merchant": fake.company(),
        "customer_id": fake.uuid4(),
        "customer_country": fake.country_code(),
        "merchant_country": fake.country_code(),
        "is_fraud": is_fraud,
        "hour": hour,
        "day_of_week": datetime.now().weekday()
    }

def run_producer(transactions_per_second=2):
    """Lance le producteur en continu."""
    print(f"Producteur démarré — {transactions_per_second} transactions/seconde")
    print("Appuie sur Ctrl+C pour arrêter\n")

    count = 0
    while True:
        try:
            transaction = generate_transaction()

            # Envoyer dans le topic Kafka
            producer.send('transactions', value=transaction)

            count += 1
            fraud_label = "🚨 FRAUD" if transaction['is_fraud'] else "✅ OK"
            print(f"[{count}] {fraud_label} | {transaction['amount']}{transaction['currency']} | {transaction['transaction_type']} | {transaction['merchant'][:30]}")

            time.sleep(1 / transactions_per_second)

        except KeyboardInterrupt:
            print(f"\nProducteur arrêté — {count} transactions envoyées")
            producer.flush()
            producer.close()
            break
        except Exception as e:
            print(f"Erreur : {e}")
            time.sleep(1)

if __name__ == "__main__":
    run_producer(transactions_per_second=2)