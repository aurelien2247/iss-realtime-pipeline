# Renvoie dans Kafka les messages des fichiers créés par export_kafka.py.
# Sert à retrouver les mêmes données sur n'importe quel PC (fichiers partagés dans les Releases GitHub du dépôt).
# Chaque message garde sa clé (l'identifiant du capteur) et ses dates d'origine.
#
# Mettre les fichiers dans data/export/ puis, depuis le dossier du projet :
#   docker compose exec notebook python /home/jovyan/scripts/replay_kafka.py      -> tous les fichiers de data/export
#   docker compose exec notebook python /home/jovyan/scripts/replay_kafka.py /home/jovyan/data/export/iss_2026-12-11.jsonl.gz
#
# Attention : rejouer deux fois le même fichier envoie les messages en double.
# Pour n'avoir que les données des fichiers, arrêter le collecteur avant : docker compose stop iss-producer

import glob
import gzip
import json
import os
import sys
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka1:9092")
TOPIC = os.getenv("TOPIC", "iss-telemetry")
EXPORT_DIR = "/home/jovyan/data/export"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


def replay(paths):
    producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, linger_ms=100, batch_size=256 * 1024)
    for path in paths:
        count = 0
        with gzip.open(path, "rb") as f:
            for line in f:
                line = line.rstrip(b"\n")
                message = json.loads(line)
                # date de réception d'origine, pour que Kafka garde le même horodatage
                date = datetime.strptime(message["ingest_ts"], DATE_FORMAT).replace(tzinfo=timezone.utc)
                producer.send(TOPIC, key=message["item"].encode("utf-8"), value=line,
                              timestamp_ms=int(date.timestamp() * 1000))
                count += 1
                if count % 100000 == 0:
                    print(f"{os.path.basename(path)} : {count} messages envoyés", flush=True)
        producer.flush()
        print(f"{os.path.basename(path)} : {count} messages rejoués dans {TOPIC}")
    producer.close()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        files = sys.argv[1:]
    else:
        files = sorted(glob.glob(f"{EXPORT_DIR}/iss_*.jsonl.gz"))
    if not files:
        print(f"Aucun fichier trouvé dans {EXPORT_DIR}")
    else:
        replay(files)
