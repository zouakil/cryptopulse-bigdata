**À dire à l'oral (expliquer de gauche à droite) :**
Ce schéma résume la circulation complète de nos données en cinq couches :
1. **Sources :** Binance en temps réel (`WebSocket`) et archives (`CSV`), l'API FRED + scraping FOMC, et GDELT toutes les `15 minutes`.
2. **Collecte & Kafka :** nos producteurs Python envoient les événements sur trois topics **Apache Kafka** (`price`, `news`, `annonces`), garantissant zéro perte grâce au tampon `acks=all`.
3. **Traitement Spark & IA GPU :** Spark Structured Streaming (`consumer_price.py`) traite les bougies toutes les `10 secondes` pour le direct, tandis que `6` jobs Spark Batch construisent les couches Silver et Gold, complétés sur GPU RTX 3070 par FinBERT et Chronos-2 LoRA.
4. **Stockage & Orchestration :** les historiques immuables vont en Parquet sur **HDFS** (`906,6 Mo`), les résultats rapides vont dans **MongoDB** (`16` collections), orchestrés par un DAG **Airflow**.
5. **Visualisation :** le tout alimente l'application **Streamlit** en trois onglets simples.