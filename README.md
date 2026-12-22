# Pedali.ma — plateforme Big Data de mobilité partagée

`producer.py` → Kafka (`trips`) → Spark Structured Streaming → MinIO (Bronze → Silver → Gold Delta) → GraphFrames / GraphX

## Versions

| Composant | Version |
|---|---|
| Spark / Scala / Java | 3.5.3 / 2.12.18 / image `apache/spark:3.5.3-python3` |
| Kafka (KRaft) | 3.8.0 |
| Connecteur `spark-sql-kafka-0-10_2.12` | 3.5.3 |
| Delta Lake (`delta-spark_2.12`) | 3.2.0 |
| GraphFrames (`io.graphframes:graphframes-spark3_2.12`) | 0.10.0 |
| GraphX (`spark-graphx_2.12`) | 3.5.3, inclus dans Spark |
| Hadoop AWS (S3A) | 3.3.4 |

Tous les JARs sont installés dans l'image par le `Dockerfile` : les notebooks n'ont besoin d'aucun accès Internet.

## Démarrage

```powershell
docker compose build
docker compose up -d
docker compose ps
```

Au premier lancement, déposer dans MinIO `data/trips_history.jsonl` sous `lake/bronze/history/`, et `data/stations.json` sous `lake/bronze/ref/` et `lake/bronze/reference/`. Le bucket `lake` et le topic `trips` (3 partitions) sont créés automatiquement.

| Interface | Adresse |
|---|---|
| JupyterLab | http://localhost:8888 |
| Spark Master (2 Workers) | http://localhost:8090 (8080 est pris par Oracle sur ce poste) |
| Workers | http://localhost:8081 et http://localhost:8082 |
| Spark UI du Driver | http://localhost:4040 (seulement pendant l'exécution d'un notebook) |
| Console MinIO | http://localhost:9001 (`minioadmin` / `minioadmin123`) |

## Exécution

Un seul notebook à la fois : *Kernel → Shut Down Kernel* avant de passer au suivant.

| Partie | Fichier |
|---|---|
| 1 — Cluster | `notebooks/01_partie1_cluster.ipynb` |
| 2 — RDD | `notebooks/02_partie2_rdd.ipynb` |
| 3 — DataFrames, SQL | `notebooks/03_partie3_dataframes.ipynb` |
| 4 — Structured Streaming | `notebooks/04_partie4_streaming_kafka.ipynb` |
| 5 — Pipeline Silver/Gold, reprise | `notebooks/05_partie5_pipeline_production.ipynb` |
| 6 — GraphFrames, comparaison, rééquilibrage | `notebooks/06_partie6_graphframes.ipynb` |
| 6 — GraphX (Scala) | `scala/GraphXAnalysis.scala` (copie montée dans Jupyter : `notebooks/GraphXAnalysisRun.scala`) |

Les notebooks 04 et 05 lancent eux-mêmes le producteur. À la main :

```powershell
docker compose exec jupyter python3 /home/spark/producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations /home/spark/data/stations.json
```

### GraphX en Scala

Le notebook 06 le lance après avoir exporté les tables. À la main :

```powershell
docker compose exec jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --conf spark.cores.max=2 --conf spark.driver.host=jupyter --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=minioadmin --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 --conf spark.hadoop.fs.s3a.path.style.access=true -i /home/spark/work/GraphXAnalysisRun.scala
```

## Contenu du lac

```
lake/
  bronze/history/            historique 50 000 événements
  bronze/trips_raw/          JSON bruts lus dans Kafka
  silver/trips_history/      historique nettoyé (Parquet, par ville)
  silver/trips_clean/        flux nettoyé et enrichi (Parquet, par ville et date)
  gold/kpi_city_10min/       KPI tumbling (Delta Lake)
  gold/kpi_city_sliding/     taux de pannes et d'annulation
  gold/user_sessions/        sessions par usager
  gold/graph_analysis/       vertices, edges, edges_period, graphx, results (par ville et type de résultat)
  checkpoints/               un dossier par requête
  _archive/                  sorties d'anciens essais
```

Ne pas supprimer un checkpoint sans vider aussi le dossier de sortie : `_spark_metadata` ferait ignorer les nouveaux batches.

## Rapport et preuves

`report/rapport_pedali.pdf` (six parties), `report/preuves/` (sorties texte), `screenshots/`.
