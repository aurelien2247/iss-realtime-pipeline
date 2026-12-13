# Exporte les messages du topic iss-telemetry dans des fichiers compressés, un fichier par jour (UTC) :
#   data/export/iss_2026-12-11.jsonl.gz
# Une ligne = un message JSON, exactement comme dans Kafka.
# Si le fichier du jour existe déjà il est remplacé (pratique pour ré-exporter une journée pas finie).
#
# Depuis le dossier du projet :
#   docker compose exec notebook python /home/jovyan/scripts/export_kafka.py              -> tous les jours
#   docker compose exec notebook python /home/jovyan/scripts/export_kafka.py 2026-12-11   -> un seul jour

import gzip
import json
import os
import sys

from kafka import KafkaConsumer, TopicPartition

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka1:9092")
TOPIC = "iss-telemetry"
EXPORT_DIR = "/home/jovyan/data/export"


def export(day=None):
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BROKER, enable_auto_commit=False)
    partitions = [TopicPartition(TOPIC, p) for p in consumer.partitions_for_topic(TOPIC)]
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)

    # on lit jusqu'aux derniers messages présents au lancement du script, puis on s'arrête
    end = consumer.end_offsets(partitions)
    todo = [p for p in partitions if consumer.position(p) < end[p]]

    os.makedirs(EXPORT_DIR, exist_ok=True)
    files = {}    # un fichier ouvert par jour
    counts = {}   # nombre de messages par jour
    total = 0

    while todo:
        batch = consumer.poll(timeout_ms=1000, max_records=5000)
        for partition, records in batch.items():
            for record in records:
                if record.offset >= end[partition]:
                    continue
                date = json.loads(record.value)["ingest_ts"][:10]
                if day and date != day:
                    continue
                if date not in files:
                    # on écrit d'abord dans un .tmp pour ne pas laisser un fichier à moitié écrit en cas d'arrêt
                    files[date] = gzip.open(f"{EXPORT_DIR}/iss_{date}.jsonl.gz.tmp", "wb", compresslevel=6)
                    counts[date] = 0
                files[date].write(record.value + b"\n")
                counts[date] += 1
                total += 1
                if total % 100000 == 0:
                    print(f"{total} messages exportés", flush=True)
        todo = [p for p in todo if consumer.position(p) < end[p]]

    consumer.close()
    for date, f in files.items():
        f.close()
        os.replace(f"{EXPORT_DIR}/iss_{date}.jsonl.gz.tmp", f"{EXPORT_DIR}/iss_{date}.jsonl.gz")
        size = os.path.getsize(f"{EXPORT_DIR}/iss_{date}.jsonl.gz") / 1e6
        print(f"iss_{date}.jsonl.gz : {counts[date]} messages, {size:.1f} Mo")
    if not files:
        print("Aucun message à exporter")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        export(sys.argv[1])
    else:
        export()
