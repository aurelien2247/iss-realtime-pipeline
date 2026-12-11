# Récupère la télémétrie de l'ISS en temps réel (NASA ISS Live, via Lightstreamer)
# et envoie chaque mesure dans le topic Kafka "iss-telemetry".
# Clé du message = identifiant du capteur, donc toutes les mesures d'un capteur vont dans la même partition.

import csv
import json
import os
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError
from lightstreamer.client import LightstreamerClient, Subscription, SubscriptionListener, ClientListener

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka1:9092")
TOPIC = "iss-telemetry"
SENSORS_FILE = os.path.join(os.path.dirname(__file__), "telemetry_dictionary.csv")

# Serveur public de la NASA
LIGHTSTREAMER_URL = "https://push.lightstreamer.com"
ADAPTER = "ISSLIVE"
FIELDS = ["Value", "TimeStamp", "Status.Class", "Status.Indicator", "Status.Color", "CalibratedData"]

# format de date lisible directement par TO_TIMESTAMP dans Flink
DATE_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


def format_date(date):
    return date.strftime(DATE_FORMAT)[:-3]  # on garde les millisecondes


def convert_iss_time(hours):
    # Le TimeStamp de l'ISS est en heures depuis le début de l'année : jour * 24 + heure (UTC).
    # Le 1er janvier est le jour 1, donc on part du 31 décembre de l'année d'avant.
    # 0 ou vide = pas de date pour ce capteur
    try:
        hours = float(hours)
    except (TypeError, ValueError):
        return None
    if hours <= 0:
        return None
    now = datetime.now(timezone.utc)
    start = datetime(now.year, 1, 1, tzinfo=timezone.utc) - timedelta(days=1)
    date = start + timedelta(hours=hours)
    # cas du changement d'année : la mesure date encore de l'année précédente
    if date - now > timedelta(days=1):
        start = datetime(now.year - 1, 1, 1, tzinfo=timezone.utc) - timedelta(days=1)
        date = start + timedelta(hours=hours)
    return format_date(date)


def read_sensors(path=SENSORS_FILE):
    # liste des identifiants de capteurs (colonne "pui" du dictionnaire)
    with open(path, newline="") as f:
        return [row["pui"] for row in csv.DictReader(f)]


def connect_kafka():
    # au lancement de docker compose, Kafka met un peu de temps à démarrer : on réessaie
    for i in range(60):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=100,
            )
        except (KafkaError, OSError) as e:
            print(f"Kafka pas encore prêt ({e}), on réessaie dans 5 s", flush=True)
            time.sleep(5)
    raise RuntimeError(f"Impossible de se connecter à Kafka ({KAFKA_BROKER})")


def create_topic():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=2, replication_factor=1)])
        print(f"Topic {TOPIC} créé", flush=True)
    except TopicAlreadyExistsError:
        pass
    admin.close()


# Les noms des méthodes (onItemUpdate, onSubscription...) sont imposés par la librairie Lightstreamer :
# elle les appelle elle-même à chaque événement.
class ISSListener(SubscriptionListener):
    def __init__(self, producer):
        self.producer = producer
        self.nb_messages = 0

    def onItemUpdate(self, update):
        # appelée à chaque nouvelle valeur d'un capteur
        sensor = update.getItemName()
        message = {
            "item": sensor,
            "value": update.getValue("Value"),
            "calibrated": update.getValue("CalibratedData"),
            "status_class": update.getValue("Status.Class"),
            "status_indicator": (update.getValue("Status.Indicator") or "").strip(),
            "status_color": update.getValue("Status.Color"),
            "timestamp_hours": update.getValue("TimeStamp"),
            "ts": convert_iss_time(update.getValue("TimeStamp")),
            "ingest_ts": format_date(datetime.now(timezone.utc)),
        }
        self.producer.send(TOPIC, key=sensor, value=message)
        self.nb_messages += 1
        if self.nb_messages % 1000 == 0:
            print(f"{self.nb_messages} messages envoyés", flush=True)

    def onSubscription(self):
        print("Abonnement actif", flush=True)

    def onSubscriptionError(self, code, message):
        print(f"Erreur d'abonnement {code} : {message}", flush=True)


class ConnectionListener(ClientListener):
    def onStatusChange(self, status):
        print(f"Lightstreamer : {status}", flush=True)

    def onServerError(self, code, message):
        print(f"Erreur serveur {code} : {message}", flush=True)


def subscribe_iss(producer, sensors=None):
    if sensors is None:
        sensors = read_sensors()
    client = LightstreamerClient(LIGHTSTREAMER_URL, ADAPTER)
    client.addListener(ConnectionListener())
    client.connect()

    # MERGE : on reçoit la dernière valeur de chaque capteur dès qu'elle change
    subscription = Subscription("MERGE", sensors, FIELDS)
    subscription.setRequestedSnapshot("yes")  # valeur actuelle de chaque capteur dès l'abonnement
    listener = ISSListener(producer)
    subscription.addListener(listener)
    client.subscribe(subscription)
    print(f"{len(sensors)} capteurs demandés", flush=True)
    return client, listener


if __name__ == "__main__":
    producer = connect_kafka()
    create_topic()
    client, listener = subscribe_iss(producer)

    # les messages arrivent dans un thread du client Lightstreamer, le programme principal attend juste
    try:
        while True:
            time.sleep(60)
            producer.flush()
    except KeyboardInterrupt:
        client.disconnect()
        producer.flush()
