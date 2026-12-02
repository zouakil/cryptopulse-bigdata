**À dire à l'oral :**
Apache Kafka (`cp-kafka:7.6.1`) joue le rôle de colonne vertébrale de l'ingestion, configuré en `acks=all` avec idempotence pour éviter tout doublon réseau.

**Organisation des 3 topics :**
- `price` (`3` partitions, clé = `symbol`) transporte les bougies `1m` en direct et le rattrapage historique.
- `news` (`1` partition, clé = `query_group`) transporte les agrégats d'actualité GDELT 15 minutes.
- `annonces` (`1` partition, clé = `event_type`) reçoit les publications FRED et FOMC.

**Transfert et précision d'architecture :**
Le consommateur Spark Streaming `consumer_price.py` lit en continu le topic `price` par micro-lots de `10 secondes` avec checkpointing et écrit dans MongoDB, avant archivage vers HDFS Parquet. Par souci de transparence, les flux `news` et `annonces` persistent aussi directement en MongoDB via leurs producteurs : des consommateurs Spark additionnels dédiés restent facilement branchables sur ces topics.