Ce schéma montre l'architecture technique complète avec ses ports et composants réels :
1. Trois sources alimentent trois producers Python (`binance`, `fred`, `gdelt`) plus le rattrapage `catch_up`.
2. Apache Kafka (`:9092`, supervisé via Kafka UI `:8081`) organise les messages en `3` topics (`price`, `news`, `annonces`).
3. Spark Streaming (`consumer_price`, 10s) consomme `price` en continu vers MongoDB, tandis que `6` jobs Spark Batch transforment l'historique sur HDFS Parquet (`:9870`) en couches Bronze, Silver et Gold.
4. La carte graphique RTX 3070 exécute FinBERT et Chronos-2 vers MongoDB (`:27017`), qui sert directement Streamlit (`:8501`) en moins de `20 ms`.