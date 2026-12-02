**À dire à l'oral (expliquer le DAG et la transparence) :**
Conformément à l'architecture cible du cours, notre DAG **Apache Airflow** (`cryptopulse_medallion_pipeline`) suit exactement l'ordre :
`Collecte → Ingestion → Spark → MongoDB (agrégation) → Visualisation`.
Sur le schéma du haut : la collecte lance le rattrapage, synchronise FRED et GDELT en parallèle, calcule FinBERT et `Q1 1s`, passe par Kafka et les `4` jobs Spark Silver/Gold, puis met à jour les agrégats IA dans MongoDB avant le dashboard Streamlit.

**Point d'honnêteté à mentionner au jury :**
Le DAG Airflow et son conteneur Docker dédié (port `8080`, profil `airflow`) sont bien implémentés et fonctionnels. Au quotidien sous Windows, pour ne pas consommer la mémoire d'un ordonnanceur permanent, notre lanceur 1-clic `start.ps1` couplé à `smart_sync.py` rejoue automatiquement la même séquence avant d'ouvrir l'interface.