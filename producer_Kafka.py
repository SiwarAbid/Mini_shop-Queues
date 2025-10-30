from kafka import KafkaProducer
import json
import time

# Connexion à Kafka 4.0.0 (KRaft)
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8') # Sérialisation JSON
)

def send_stock_update(source, product_id, change_quantity):
    """
    Envoie un message de mise à jour de stock.
    Source: 'web_site_order' ou 'admin_interface'.
    """
    message = {
        'timestamp': time.time(),
        'source': source,
        'product_id': product_id,
        'change': change_quantity 
    }
    
    # Envoi au topic 'stock_updates'
    future = producer.send('stock_updates', value=message)
    
    try:
        record_metadata = future.get(timeout=10)
        print(f" [✓] Message envoyé par {source} : {message['change']} pour {product_id}")
    except Exception as e:
        print(f" [✗] Échec de l'envoi : {e}")

# --- Simuler l'activité ---
send_stock_update('web_site_order', product_id='PROD_XYZ', change_quantity=-2) # 2 articles vendus
send_stock_update('admin_interface', product_id='PROD_ABC', change_quantity=50) # 50 articles ajoutés (réappro)

producer.close()