from kafka import KafkaConsumer
import json

# Simulation de la base de données de stock (état initial)
current_stock = {'PROD_XYZ': 50, 'PROD_ABC': 100}

# Connexion à Kafka 4.0.0 (KRaft)
consumer = KafkaConsumer(
    'stock_updates',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='stock-processor-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(' [*] Microservice de Stock démarré. En attente de mises à jour...')

try:
    for message in consumer:
        data = message.value
        product_id = data.get('product_id')
        change = data.get('change')
        source = data.get('source')
        
        if product_id and change is not None:
            
            # Application de la mise à jour
            current_stock[product_id] = current_stock.get(product_id, 0) + change
            
            print("---------------------------------")
            print(f" [->] Action reçue de : {source}")
            print(f" [Log] Modification de {change} pour {product_id}")
            print(f" [DB] Nouveau stock pour {product_id} : {current_stock[product_id]}")
            
        else:
            print(f" [!] Message invalide reçu: {data}")

except KeyboardInterrupt:
    print("\nArrêt du consommateur.")
finally:
    consumer.close()