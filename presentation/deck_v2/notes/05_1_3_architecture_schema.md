Voici la circulation complète des données de gauche à droite en cinq couches :
1. Les sources externes : cours Binance temps réel et archives, API FRED avec scraping du calendrier Fed, et flux presse GDELT toutes les 15 minutes.
2. Les collecteurs et le rattrapage poussent les messages dans trois topics Apache Kafka (`price`, `news`, `annonces`).
3. Spark Streaming traite le direct toutes les 10 secondes pendant que les jobs batch préparent les couches agrégées et que la carte graphique exécute FinBERT et Chronos-2.
4. Les historiques immuables sont conservés en Parquet sous HDFS (`906 Mo`), tandis que les résultats prêts à lire vont dans MongoDB (`16` collections), orchestrés par un DAG Airflow.
5. Enfin, l'application Streamlit présente l'ensemble en trois vues simples.