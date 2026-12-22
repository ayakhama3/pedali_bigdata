# Pedali.ma — Rapport final du jalon 2

**Parties 4 à 6 : streaming Kafka, pipeline de production, GraphFrames et GraphX**  
Exécution locale Docker Compose — 22 décembre 2026  
Spark 3.5.3 · Scala 2.12.18 · Kafka 3.8.0 · Delta Lake 3.2.0 · GraphFrames 0.10.0

## 1. Architecture et exécution

Le producteur Python publie les transitions de trajets dans le topic Kafka `trips` (trois partitions). Spark Structured Streaming lit Kafka, décode le JSON avec un schéma typé, applique le watermark et le dédoublonnage, joint le référentiel stations, puis écrit les couches dans MinIO/S3A. Le bucket `lake` contient Bronze (JSON), Silver (Parquet partitionné par ville et date), Gold (Delta par ville et fenêtres de dix minutes) et les checkpoints. Les analyses GraphFrames et GraphX s’appuient sur les mêmes tables d’arêtes et de sommets.

Services de démonstration : [JupyterLab](http://localhost:8888), [Spark Master UI](http://localhost:8090), [console MinIO](http://localhost:9001). Les packages Spark Kafka, Delta et GraphFrames ont été résolus avec Spark 3.5.3 / Scala 2.12.

## 2. Structured Streaming et pipeline

La partie 4 consomme Kafka, affiche les événements et agrégats en console, et écrit Bronze en JSON avec checkpoints dédiés. La partie 5 applique `dropDuplicates(trip_id,status,event_time)` avec watermark, joint les stations, ajoute `trip_band`, écrit Silver Parquet, puis calcule les fenêtres tumbling 10 min, sliding 10 min / 5 min et les sessions utilisateur de 5 min. Les KPI tumbling sont écrits en Delta.

Une exécution d’intégration `Trigger.AvailableNow` a terminé les requêtes Bronze, Silver, Gold, sliding et sessions (`PART4/5 STREAM DONE`). Les exports Delta ont un historique consultable via `DESCRIBE HISTORY`; une exécution a enregistré les epochs streaming 0 et 1, dont 15 lignes finales dans l’epoch 1. Le producteur Kafka a été utilisé pour injecter plusieurs lots de test. Le checkpoint conserve la progression de chaque requête; chaque sink a son propre checkpoint.

Le watermark de dix minutes borne l’état et peut écarter d’une agrégation les événements arrivant au-delà de cette durée, alors que Bronze conserve le message brut si celui-ci est consommé par son sink. Delta committe atomiquement ses fichiers et son log; les écritures console ne fournissent pas de garantie exactly-once. La reprise a été testée avec un checkpoint persistant : 20 messages avant arrêt, puis 20 après redémarrage; le sink contenait 40 lignes uniques (20 nouvelles), sans retraitement du premier lot. Spark gère ses offsets dans le checkpoint, donc `kafka-consumer-groups.sh --describe --all-groups` n’affiche pas de groupe Kafka dédié à ces requêtes.

## 3. Graphe sur l’historique de 50 000 événements

L’historique `data/trips_history.jsonl` a été chargé en Bronze puis analysé avec GraphFrames. Le jeu comprend 50 000 événements; 15 918 trajets ENDED comportent les stations nécessaires à la construction du graphe. L’analyse obtient 400 sommets stations, 12 234 arêtes agrégées orientées et 284 boucles conservées à part. Les motifs aller-retour totalisent 3 588 couples orientés observés dans les deux sens.

Le scénario touristique injecté à Marrakech est retrouvé : douze arêtes agrégées entre `S-MAR-002`, `S-MAR-004` et `S-MAR-005`, et le cycle attendu A→B→C→A est présent. La station `S-CAS-074` est bien identifiée comme source de flux : journée 0 arrivée / 63 départs (solde −63, soit −3,15 capacités); matin 0 / 29 (−1,45 capacité); soir 0 / 20 (−1,00 capacité).

Le scénario pendulaire est confirmé par les types de zones : le matin, résidentiel→affaires totalise 1 594 trajets contre 25 en sens inverse; le soir, 73 résidentiel→affaires contre 1 572 affaires→résidentiel. En journée, les flux sont plus équilibrés (587 contre 449).

Avec le même seuil de convergence (`tol=0.0001`), GraphFrames et GraphX donnent une corrélation de Pearson de 1,000 sur les 400 sommets et les mêmes dix stations en tête : `S-MAR-001`, `S-CAS-002`, `S-RAB-001`, `S-TNG-007`, `S-RAB-002`, `S-CAS-001`, `S-TNG-001`, `S-MAR-008`, `S-CAS-003`, `S-TNG-058`. La première comparaison avait montré une divergence; elle a permis de corriger la matérialisation du mapping VertexId→station dans GraphX. Les recommandations utilisent le seuil explicite |solde/capacité| ≥ 0,25; elles restent des signaux de flux et ne remplacent pas l’inventaire de véhicules.

La visualisation du réseau (80 sommets centraux et 180 arêtes fréquentes) est jointe : `screenshots/p6_graph_network_50k.png`. Les tables complètes se trouvent sous `lake/gold/graph_analysis/history50k/` (vertices, edges, balance, pagerank, roundtrips et tour_cycles).

## 4. GraphX Scala

Le programme Scala lit les exports Parquet du même graphe 50k, construit les VertexId numériques, puis calcule degrés entrants/sortants, PageRank, composantes connexes et plus courts chemins vers les gares de référence `S-CAS-001`, `S-RAB-001`, `S-MAR-001` et `S-TNG-001`. Les exports réussis sont dans `lake/gold/graph_analysis/history50k/graphx/`. Les sorties conservent à présent l’identifiant de station en plus du VertexId pour la comparaison avec GraphFrames.

GraphFrames exprime les motifs, agrégats pondérés et PageRank sur DataFrames; GraphX expose les algorithmes sur RDD et VertexId. Le mapping des IDs est trié et matérialisé avant les jointures. Les deux PageRank utilisent maintenant `tol=0.0001`; les sorties indépendantes se trouvent dans `report/graph-converged-comparison.json`.

## 5. Résultats, limites et preuves

Le test 50k confirme les trois scénarios injectés : boucle touristique, station `S-CAS-074` qui se vide et flux pendulaires inversés matin/soir. Le petit flux de démonstration a aussi créé certains fichiers Bronze JSON vides lorsque ses offsets étaient consommés par une exécution précédente; pour une capture nette, lancer le producteur après le sink Bronze ou repartir avec un checkpoint de démonstration neuf.

Les captures de l’architecture et des jalons 1–3 sont dans `screenshots/p1_*` à `screenshots/p3_*`. La visualisation graphe du jalon 2 est `screenshots/p6_graph_network_50k.png`. Les preuves JSON chiffrées sont dans `report/graph50k-results.json`, `report/graph-comparison.json`, `report/commute50k.json` et `report/checkpoint-resume.json`. Les rendus contrôlés du rapport sont dans `screenshots/rapport_page_1.png` à `rapport_page_3.png`; les interfaces live sont accessibles via les liens ci-dessus.

## 6. Commandes de lancement

```powershell
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
python producer/producer.py --mode kafka --rate 20
```

Ouvrir dans Jupyter `04_partie4_streaming_kafka.ipynb`, `05_partie5_pipeline_production.ipynb`, puis `06_partie6_graphframes.ipynb`. Pour GraphX, `scala/GraphXAnalysis.scala` est le programme Scala; `notebooks/GraphXAnalysisRun.scala` donne le lancement Spark Shell sur les exports 50k.
