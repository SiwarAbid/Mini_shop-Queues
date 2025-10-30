import pika

# 1. PARAMÈTRES DE CONNEXION
HOST = 'localhost' # Ou l'adresse IP de votre serveur RabbitMQ
PORT = 5672
VHOST = '/'        # Vhost par défaut

# 2. DÉFINITION DES COMPOSANTS
EXCHANGE_NAME = 'eshop_topic_events'
EXCHANGE_TYPE = 'topic'

QUEUE_EMAIL = 'queue_email_service'
QUEUE_SMS = 'queue_sms_service'
QUEUE_ARCHIVE = 'queue_archive_log'

# Dictionnaire des Bindings : {Queue: Routing Key}
BINDINGS = {
    QUEUE_EMAIL: '#.email.#',        # Capturer tous les événements marqués 'email'
    QUEUE_SMS: 'expedition.*',       # Capturer tous les événements marqués 'expedition'
}

def setup_rabbitmq():
    """Se connecte à RabbitMQ et déclare tous les composants nécessaires."""
    try:
        # Établir la connexion
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=HOST, port=PORT, virtual_host=VHOST)
        )
        channel = connection.channel()

        print(f"Connexion établie à RabbitMQ sur {HOST}:{PORT}")

        # --- ÉTAPE 1: DÉCLARATION DE L'EXCHANGE ---
        # 'durable=True' garantit que l'Exchange survit aux redémarrages de RabbitMQ
        channel.exchange_declare(
            exchange=EXCHANGE_NAME,
            exchange_type=EXCHANGE_TYPE,
            durable=True
        )
        print(f"Exchange '{EXCHANGE_NAME}' (topic) déclaré.")

        # --- ÉTAPE 2: DÉCLARATION DES QUEUES ---
        for queue_name in BINDINGS.keys():
            # 'durable=True' garantit que la Queue survit aux redémarrages
            channel.queue_declare(queue=queue_name, durable=True)
            print(f"Queue '{queue_name}' déclarée.")

        # --- ÉTAPE 3: CRÉATION DES BINDINGS ---
        for queue, routing_key in BINDINGS.items():
            channel.queue_bind(
                exchange=EXCHANGE_NAME,
                queue=queue,
                routing_key=routing_key
            )
            print(f"Binding créé : '{EXCHANGE_NAME}' -> '{queue}' avec clé '{routing_key}'")

        connection.close()
        print("\nConfiguration terminée avec succès.")

    except pika.exceptions.AMQPConnectionError as e:
        print(f"\nERREUR DE CONNEXION : Impossible de se connecter à RabbitMQ sur {HOST}:{PORT}.")
        print("Vérifiez que le service RabbitMQ est bien en cours d'exécution et accessible.")
        print(f"Détail de l'erreur : {e}")
    except Exception as e:
        print(f"\nUne erreur inattendue s'est produite : {e}")

if __name__ == '__main__':
    setup_rabbitmq()