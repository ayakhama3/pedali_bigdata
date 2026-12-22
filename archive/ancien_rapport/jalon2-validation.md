# Validation du jalon 2

Validation effectuée le 22/12/2026 sur Docker Compose, Spark 3.5.3, Scala 2.12.18, Kafka 3.8.0, Delta Lake 3.2.0 et GraphFrames 0.10.0.

## Résultats réels

- Topic Kafka `trips` : 3 partitions; producer Kafka testé avec plusieurs lots.
- Structured Streaming : Bronze JSON, Silver Parquet, Delta Gold tumbling, sorties sliding et session exécutées avec checkpoints dédiés. L’historique Delta a été lu avec `DESCRIBE HISTORY`.
- Reprise : 20 messages avant arrêt, 20 nouveaux après relance avec le même checkpoint; 40 lignes finales, 40 uniques, aucune relecture des 20 premières.
- Analyse GraphFrames sur les 50 000 événements : 15 918 trajets ENDED utiles, 400 sommets, 12 234 arêtes orientées, 284 boucles, 3 588 allers-retours et cycle touristique Marrakech confirmé (12 arêtes candidates, 1 cycle A→B→C→A).
- Déséquilibre injecté retrouvé à `S-CAS-074` : −63 trajets sur la journée (0 arrivée, 63 départs), −29 le matin, −20 le soir.
- Flux pendulaires retrouvés : résidentiel→affaires / affaires→résidentiel = 1 594/25 le matin, 73/1 572 le soir, 587/449 en journée.
- GraphX a produit degrés entrants/sortants, degrés, PageRank, composantes connexes et chemins vers les quatre gares.
- PageRank convergé GraphFrames/GraphX : Pearson 1,000 sur 400 sommets; recouvrement des top 10 : 10/10. Les degrés sortants concordent exactement (écart maximal 0 sur 400 sommets).
- Le CLI Kafka consumer groups ne liste aucun groupe Spark persistant; Spark Structured Streaming conserve les offsets dans ses checkpoints, démontrés par le test de reprise ci-dessus.
- Visualisation enregistrée dans `screenshots/p6_graph_network_50k.png`; rapport PDF final dans `rapport_final_jalon2.pdf`.

## Fichiers de preuve

- `graph50k-results.json` : motifs, soldes, recommandations et PageRank.
- `commute50k.json` : vérification chiffrée des flux pendulaires.
- `checkpoint-resume.json` : comptages avant/après reprise.
- `graph-comparison.json` : comparaison initiale ayant révélé le mapping instable.
- `graph-converged-comparison.json` : comparaison après correction, corrélation 1,000.
- `../screenshots/p6_graph_network_50k.png` : graphe exporté depuis les résultats réels.
- `../screenshots/rapport_page_1.png` à `rapport_page_3.png` : rendus contrôlés du rapport.

## Périmètre des preuves d’exploitation

Le traitement et les exports analytiques ont été vérifiés dans les conteneurs et dans MinIO. Les captures historiques `p1_*` à `p3_*` documentent le cluster et les jalons précédents. Pour la soutenance, la démonstration console et la reprise après arrêt avec offsets avant/après doivent être capturées en direct, car les journaux précédents ont consommé des offsets avant certains sinks Bronze.
