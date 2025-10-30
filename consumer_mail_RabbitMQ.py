
import pika
import json
import time
import smtplib # Laisser l'import pour la structure du code

# --- PARAMÈTRES DE BASE (Doivent correspondre à setup_rabbitmq.py) ---
HOST = 'localhost'
EXCHANGE_NAME = 'eshop_topic_events'
QUEUE_EMAIL = 'queue_email_service'
BINDING_KEY = '*.email.#' # Clé de liaison pour capturer les messages destinés à l'email
# -------------------------------------------------------------------

# Simulation de la fonction d'envoi de mail
def send_email(data):
    # Les données reçues sont le payload du Producteur.
    print(f"--- Envoi de mail à : {data.get('email', 'N/A')}")
    print(f"--- Sujet : {data.get('subject', 'Pas de sujet')}")
    print(f"--- Corps : {data.get('body', 'Pas de corps de message')}")
    time.sleep(1) # Simuler un délai d'envoi
    print("--- Mail envoyé avec succès ! ---")

# Fonction de callback pour traiter les messages
def callback(ch, method, properties, body):
    # 'method.routing_key' contient la clé exacte utilisée par le producteur (ex: commande.nouvelle.email.archive)
    print(f" [x] Reçu message avec clé de routage: {method.routing_key}")
    
    try:
        data = json.loads(body)
        print(f" [x] Traitement de la notification : {data.get('type', 'Inconnu')}")
        send_email(data)
        
        # Reconnaissance explicite du message (ACK)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        
    except json.JSONDecodeError as e:
        print(f" [!] Erreur de décodage JSON : {e}. Rejet du message.")
        # Rejeter sans remettre en file d'attente (requeue=False)
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False) 
        
    except Exception as e:
        print(f" [!] Erreur lors de l'envoi du mail : {e}. Remise en file d'attente.")
        # Rejeter en remettant en file d'attente (requeue=True)
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=True) 

# 1. Connexion à RabbitMQ
try:
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=HOST))
    channel = connection.channel()
except pika.exceptions.AMQPConnectionError:
    print(f"ERREUR: Connexion à RabbitMQ impossible sur {HOST}. Assurez-vous que le service est démarré.")
    exit()

# 2. Déclaration (Assurance) des composants (même si setup_rabbitmq.py a été exécuté)
# Cela garantit que la queue et l'exchange existent avant de consommer
channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='topic', durable=True)
channel.queue_declare(queue=QUEUE_EMAIL, durable=True) 

# 3. Binding de la Queue (Assurance)
channel.queue_bind(exchange=EXCHANGE_NAME, queue=QUEUE_EMAIL, routing_key=BINDING_KEY)

# 4. Préparation à la consommation
# basic_qos(prefetch_count=1) : ne donne qu'un message à la fois au consommateur. 
# Le prochain message ne sera délivré qu'après l'ACK.
channel.basic_qos(prefetch_count=1) 
channel.basic_consume(queue=QUEUE_EMAIL, on_message_callback=callback)

print(f' [*] Service Email démarré. En attente de messages sur la queue "{QUEUE_EMAIL}".')
print(' [*] Pour quitter, appuyez sur CTRL+C')

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nArrêt du consommateur.")
    channel.stop_consuming()
    connection.close()
    print("Connexion à RabbitMQ fermée.")