Cette diapositive résume de façon simple l'objectif principal de chaque brique Apache Spark dans le pipeline :
- **`consumer_price` (Streaming `10s`) :** lire les bougies 1 min publiées dans le topic Kafka `price`, les enregistrer en base et déclencher les alertes d'activité anormale en direct.
- **`1. archive_job` (Batch) :** exporter l'historique des bougies 1 min depuis MongoDB vers HDFS au format Parquet compressé.
- **`2. baseline_job` (Batch) :** calculer le niveau d'activité habituel (« normal ») par crypto et par heure UTC afin de calibrer les alertes temps réel.
- **`3. metrics_job` (Batch) :** recalculer les alertes sur les périodes passées après un arrêt machine ou un rattrapage d'archives.
- **`4. silver_resample_job` (Batch) :** agréger les bougies 1 min en bougies `1 heure` et `1 jour`, et synchroniser les tables macro et presse sur HDFS.
- **`5. regime_job` (Batch) :** croiser les cours journaliers et les séries macro décalées pour classifier l'état du marché (Bull / Bear).
- **`6. event_study_job` (`+ q1_1s`, Batch) :** mesurer la réaction exacte des prix et de la presse autour des annonces américaines pour répondre aux questions `Q1`, `Q2` et `Q3`.