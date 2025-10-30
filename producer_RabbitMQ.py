

import pika
import json
import time

# --- PARAMÈTRES DE BASE ---
HOST = 'localhost'
EXCHANGE_NAME = 'eshop_topic_events'

# Clé de routage conforme aux BINDINGS définis dans setup_rabbitmq.py :
# Elle doit contenir 'email' pour atteindre 'queue_email_service' (*.email.#)
# Elle doit contenir '#' pour atteindre 'queue_archive_log' (#)
ROUTING_KEY = 'commande.nouvelle.email.archive'
# --------------------------

# 1. Connexion à RabbitMQ
# Il n'est pas nécessaire de déclarer l'Exchange ici car setup_rabbitmq.py l'a fait.
# Cependant, le faire ici est une bonne pratique pour garantir son existence.
try:
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=HOST))
    channel = connection.channel()
    print(f"Connexion établie à RabbitMQ sur {HOST}")

    # Déclaration de l'Exchange (Assurance que l'Exchange existe)
    channel.exchange_declare(
        exchange=EXCHANGE_NAME, 
        exchange_type='topic',
        durable=True  # Doit correspondre à la déclaration dans setup_rabbitmq.py
    )
    
except pika.exceptions.AMQPConnectionError:
    print("ERREUR: Connexion à RabbitMQ impossible. Assurez-vous que le service est démarré.")
    exit()

# 2. Création du message (payload)
user_data = {
    'timestamp': time.time(),
    'client_id': 123,
    'email': 'abidsiwar371@gmail.com',
    'order_ref': 'O-2025-001',
    'type': 'ORDER_CONFIRMATION',
    'subject': 'Confirmation de commande',
    'body': 'Votre commande est confirmée et en cours de préparation.'
}
message = json.dumps(user_data)

# 3. Publication du message
# Utilisation de l'EXCHANGE_NAME et de la ROUTING_KEY définis
channel.basic_publish(
    exchange=EXCHANGE_NAME,
    routing_key=ROUTING_KEY,
    body=message,
    properties=pika.BasicProperties(
        delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE # Rendre le message durable
    )
)
print(f" [x] Message publié sur l'Exchange '{EXCHANGE_NAME}' avec la clé '{ROUTING_KEY}'")
print(f" [x] Payload: {message}")

connection.close()
print("Connexion à RabbitMQ fermée.")