import json
from kafka import KafkaConsumer

# Connexion au topic Kafka
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers=['localhost:9093'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',  # lire depuis le début
    group_id='debug-consumer-v2'
)

print("Consommateur démarré — lecture du topic 'transactions'\n")

for message in consumer:
    tx = message.value
    fraud_label = "🚨 FRAUD" if tx['is_fraud'] else "✅ OK"
    print(f"{fraud_label} | {tx['amount']}{tx['currency']} | {tx['transaction_type']} | {tx['merchant'][:30]}")