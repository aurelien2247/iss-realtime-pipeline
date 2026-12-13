# Analyse en temps réel de la télémétrie de la Station Spatiale Internationale

**Pipeline de streaming Kafka et Apache Flink, data lake S3 et dashboard temps réel**

Projet réalisé dans le cadre de l'ue *Big Data* (IMT Atlantique, 3A), réalisé en groupe par :

<p align="center">
  <a href="https://github.com/Zaphhhhh" title="Noé Charles"><img src="https://github.com/Zaphhhhh.png?size=180" width="90" alt="Noé Charles"></a>
  <a href="https://github.com/aurelien2247" title="Aurélien Moignet"><img src="https://github.com/aurelien2247.png?size=180" width="90" alt="Aurélien Moignet"></a>
  <!-- Ajouter les membres du groupe sur le même modèle, séparés par :
  &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;  -->
  <a href="https://github.com/yohann69" title="Yohann Chavanel"><img src="https://github.com/yohann69.png?size=180" width="90" alt="Yohann Chavanel"></a>
  <a href="https://github.com/nathanmariedev" title="Nathan Marie"><img src="https://github.com/nathanmariedev.png?size=180" width="90" alt="Nathan Marie"></a>
  <a href="https://github.com/MathildeBurgevin" title="Mathilde Burgevin"><img src="https://github.com/MathildeBurgevin.png?size=180" width="90" alt="Mathilde Burgevin"></a>

</p>

<p align="center">
  <a href="https://github.com/aurelien2247/iss-realtime-pipeline"><img src="https://img.shields.io/badge/Code_et_données-GitHub-181717?logo=github&logoColor=white&style=for-the-badge" alt="Repo GitHub du projet"></a>
  <a href="https://lightstreamer.com/customer-story/how-nasa-is-using-lightstreamer/"><img src="https://img.shields.io/badge/API-NASA_ISS_Live-0B3D91?logo=nasa&logoColor=white&style=for-the-badge" alt="API NASA ISS Live"></a>
  <a href="https://lightstreamer.com"><img src="https://img.shields.io/badge/Flux-Lightstreamer-F7941D?style=for-the-badge" alt="Lightstreamer"></a>
</p>

Le projet collecte en continu la télémétrie publique de l'ISS (position, attitude, panneaux solaires, environnement cabine, réservoirs…) diffusée en push par Lightstreamer, l'envoie dans Kafka, puis la traite avec Flink en batch et en streaming. Les données sont stockées dans un data lake S3 (Garage) en Parquet, et les résultats du streaming alimentent un dashboard temps réel.

- `docker-compose.yml` : la stack (Kafka, Flink, Garage, Jupyter, collecteur)
- `producer/` : le collecteur qui s'abonne au flux ISS et envoie chaque mesure dans Kafka
- `data/telemetry_dictionary.csv` : la description des capteurs ISS (identifiant, catégorie, unité)

## Lancer le projet

```bash
git clone https://github.com/aurelien2247/iss-realtime-pipeline.git
cd iss-realtime-pipeline
docker compose up -d --build
```

Le collecteur démarre tout seul et remplit Kafka. Une fois la stack lancée, les interfaces sont accessibles ici :

<p align="center">
  <a href="http://localhost:8888"><img src="https://img.shields.io/badge/Jupyter-localhost:8888-F37626?logo=jupyter&logoColor=white&style=for-the-badge" alt="Jupyter"></a>
  <a href="http://localhost:8081"><img src="https://img.shields.io/badge/Flink-localhost:8081-E6526F?logo=apacheflink&logoColor=white&style=for-the-badge" alt="Flink"></a>
  <a href="http://localhost:8082"><img src="https://img.shields.io/badge/Kafka_UI-localhost:8082-231F20?logo=apachekafka&logoColor=white&style=for-the-badge" alt="Kafka UI"></a>
  <a href="http://localhost:8080"><img src="https://img.shields.io/badge/Garage_S3-localhost:8080-4B8BBE?style=for-the-badge" alt="Garage UI"></a>
</p>

Pour tout arrêter (les données de Kafka et de Garage sont conservées) :

```bash
docker compose down
```

## Partager les données

Chacun a son propre Kafka, qui ne contient que ce que son collecteur a reçu pendant que son PC était allumé. Pour que tout le groupe travaille sur les mêmes données, on les exporte en fichiers et on les publie dans les [Releases](https://github.com/aurelien2247/iss-realtime-pipeline/releases) du dépôt (trop gros pour git).

Exporter le topic `iss-telemetry` (un fichier par jour dans `data/export/`) puis publier :

```bash
docker compose exec notebook python /home/jovyan/scripts/export_kafka.py
gh release create data-2026-12-13 data/export/*.jsonl.gz --title "Données ISS au 13/12/2026"
```

Récupérer les fichiers d'une release et les rejouer dans son Kafka :

```bash
gh release download data-2026-12-13 --dir data/export
docker compose stop iss-producer   # facultatif : pour n'avoir que les données des fichiers
docker compose exec notebook python /home/jovyan/scripts/replay_kafka.py
```

Sans `gh`, les fichiers se téléchargent aussi depuis la page Releases, à mettre dans `data/export/`.
