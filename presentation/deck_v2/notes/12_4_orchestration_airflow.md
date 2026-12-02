Pour automatiser ce cycle de bout en bout, nous avons défini le DAG Apache Airflow `cryptopulse_medallion_pipeline` qui enchaîne toutes les 6 heures :
1. Collecte et rattrapage (prix puis FRED/GDELT en parallèle, suivis de FinBERT et de l'étude 1s).
2. Bus Kafka et ingestion streaming.
3. Jobs Spark Silver et Gold.
4. Mise à jour des agrégats et prévisions dans MongoDB.
5. Actualisation du dashboard Streamlit.
Le DAG tourne dans le conteneur Airflow (port 8080) et peut aussi être rejoué automatiquement à la demande au démarrage via `start.ps1`.