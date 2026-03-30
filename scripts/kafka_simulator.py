# kafka_simulator.py
# Ce fichier simule Kafka avec une simple liste en mémoire.
# Dans un vrai projet, on utiliserait la librairie "confluent-kafka".

# Notre "topic Kafka" est juste une liste Python
topic_ventes = []

def envoyer_message(message: dict):
    """Ajoute un message dans le topic (simule un producer Kafka)."""
    topic_ventes.append(message)

def lire_messages():
    """Retourne tous les messages du topic (simule un consumer Kafka)."""
    return topic_ventes

def vider_topic():
    """Vide le topic (utile pour les tests)."""
    topic_ventes.clear()
