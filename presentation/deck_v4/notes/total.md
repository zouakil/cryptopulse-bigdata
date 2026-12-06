# 01_couverture

Bonjour à tous. Je vous présente **CryptoPulse**, un projet Big Data complet qui collecte, stocke et croise les cours crypto seconde/minute, les annonces économiques américaines et la presse financière mondiale.
L'objectif est double : répondre de manière rigoureuse à des questions concrètes sur le marché (`245` chocs à la seconde, `157 416` titres notés par FinBERT, `700` jours évalués sans fuite), tout en maîtrisant une véritable chaîne d'ingénierie Big Data (Kafka, Spark Streaming & Batch, HDFS Parquet, MongoDB et Airflow).

---

# 02_sommaire

Notre présentation suit strictement cinq grandes parties : d'abord le contexte et les questions posées sur les marchés et les actualités, ensuite la collecte et l'ingestion Kafka avec le détail exact des topics et sorties d'API, puis le traitement distribué Spark (chacun des 6 jobs batch), les données exactes de FinBERT/Chronos-2 et le stockage HDFS/MongoDB, l'orchestration Airflow et Docker, et enfin les réponses chiffrées à nos questions.

---

# 03_1_1_problematique

Le point de départ du projet part d'une question concrète : Bitcoin, Ethereum et Solana cotent 24h/24 et subissent des mouvements brutaux lors des annonces américaines (CPI, FOMC, NFP) et des vagues d'actualités.
Trois défis expliquent l'intérêt d'une approche Big Data rigoureuse :
1. Répondre à trois questions marché précises (`Q3` : ampleur des chocs macro ; `Q1` : quelle crypto réagit la première sous la seconde ; `Q2` : la presse anticipe-t-elle le marché ou ne fait-elle que suivre après coup ?).
2. Éliminer les pièges entre actualités et économie : faux positifs lexicaux (ex. la ville *"Solana Beach"*), ton générique insuffisant pour la finance, et retard officiel de publication des séries macro (pour ne jamais lire le futur).
3. Relier `13+ millions` de bougies sans perte malgré les arrêts machine, et restituer des résultats honnêtes sur ce que l'IA sait prédire ou non.

---

# 04_1_2_solution_proposee

Pour répondre à ces trois enjeux, CryptoPulse croise les données à trois échelles (`1s`, `1m`, `15m`), filtre les faux noms avant de scorer les `157 416` titres avec **FinBERT GPU**, et recale les `18` séries macro **FRED** à leur date légale de sortie.
Le tableau de droite résume à quoi sert chaque source : **Binance** fournit l'historique 2017–2026 et la résolution `1s`/`1m` (`Q1`/`Q3`), **FRED + calendrier FOMC** calent l'instant exact `t = 0` (`533` chocs US), et **GDELT + FinBERT** fournissent le signal presse (`Q2` et prévision du risque).

---

# 05_1_3_architecture_schema

Ce schéma montre l'architecture technique complète avec ses ports et composants réels :
1. Trois sources alimentent trois producers Python (`binance`, `fred`, `gdelt`) plus le rattrapage `catch_up`.
2. Apache Kafka (`:9092`, supervisé via Kafka UI `:8081`) organise les messages en `3` topics (`price`, `news`, `annonces`).
3. Spark Streaming (`consumer_price`, 10s) consomme `price` en continu vers MongoDB, tandis que `6` jobs Spark Batch transforment l'historique sur HDFS Parquet (`:9870`) en couches Bronze, Silver et Gold.
4. La carte graphique RTX 3070 exécute FinBERT et Chronos-2 vers MongoDB (`:27017`), qui sert directement Streamlit (`:8501`) en moins de `20 ms`.

---

# 06_2_1_sources_outputs

Voici précisément ce que renvoie chaque source et où elle est stockée dès l'arrivée :
- **API Binance WS & REST :** à chaque bougie d'1 minute fermée (`k["x"] == True`), il sort un objet JSON avec `symbol`, `open_time`, `close_time`, OHLCV, `quote_volume` et `trades`, envoyé directement dans le topic Kafka `price`. Pour Q1, l'API REST renvoie aussi les bougies à `1 seconde`.
- **API FRED + Web Scraping FOMC :** `fred_producer` interroge toutes les heures `18` séries (`date`, `value` + vraies dates de publication) et `BeautifulSoup4` parse `federalreserve.gov` pour convertir les communiqués FOMC (`14:00 NY`) en `t0_utc`. Les JSON bruts vont en Bronze HDFS, puis sur le topic `annonces` et dans MongoDB (`macro_events`, `macro_daily`).
- **CSV Binance & TSV GDELT :** les archives ZIP mensuelles `data.binance.vision` (`12` colonnes) permettent de rejouer `13,07 M` bougies manquées dans Kafka ; les lots ZIP GDELT (27 colonnes TSV toutes les `15 min`) donnent URL, `V2Tone` et `<PAGE_TITLE>`, vers le topic `news` et MongoDB.
- **Autres & FinBERT :** FinBERT ajoute sur chaque titre `finbert_pos/neg/neu`, `finbert_score` et `finbert_label` dans `news_articles`.

---

# 07_2_2_preparation_schema

Avant l'analyse, la donnée brute passe par quatre étapes : nettoyage des lignes TSV GDELT incomplètes et rejet des URL `<PAGE_LINKS>`, déduplication garantie par index uniques MongoDB et Spark, comblement automatique des trous horaires après arrêt (`catch_up.py`), et normalisation en UTC avec décalage réel des séries FRED.
Le schéma de droite montre les champs standardisés conservés (`product_id` mappé au symbole unifié `"BTCUSDT"`, `price` numérique et `date_price` en UTC ISO) enrichis par le volume et les scores.

---

# 08_2_3_ingestion_kafka_details

Côté Kafka (`cp-kafka:7.6.1`, rétention `168 heures` soit 7 jours, `acks=all`), il y a un point essentiel à bien expliquer au jury : nous avons **3 producers** et **3 topics**, mais **`1` seul consumer Spark Streaming continu (`consumer_price.py`)** !
- Le producer **Binance** publie chaque minute dans le topic `price` (`3` partitions avec **clé = `symbol`** pour garder les bougies d'une même crypto strictement dans l'ordre chronologique). Ce sont exactement ces **messages JSON de bougies d'1 minute** (visibles en bas à gauche) qui sont lus toutes les `10 s` par `consumer_price.py` vers MongoDB `prix_crypto` et `live_metrics`.
- Pour les topics `annonces` (`fred_producer`, toutes les `3600 s`) et `news` (`gdelt_producer`, toutes les `900 s`), comme la fréquence est beaucoup plus faible, les producers publient dans Kafka tout en écrivant aussi directement dans MongoDB — il est donc inutile d'avoir 2 consumers Spark Streaming permanents supplémentaires, même si l'architecture permet d'en brancher à tout moment.

---

# 09_3_1_unification_references

Sur plusieurs sources, les noms divergent : tout comme on doit regrouper `"DELL XPS-9000"` et `"Dell XPS 9000 i7"` sous `"Dell XPS 9000"` sans jamais les confondre avec `"Dell XPS 2000"`, tout en éliminant les références hors sujet, CryptoPulse unifie les variantes textuelles (`bitcoin`, `BTC`, `spot-bitcoin`) vers `BTCUSDT`, garde chaque actif séparé, et rejette explicitement les faux positifs comme la ville **"Solana Beach"** ou des mots contenant `"ether"` comme `"together"`.

---

# 10_3_2a_spark_jobs

Voici exactement ce que fait chaque composant **Apache Spark** de bout en bout :
- **Streaming continu (`consumer_price.py`, trigger 10s) :** lit Kafka `price`, calcule rendement log `ret_1m` et amplitude `range_pct`, écrit `prix_crypto`, et calcule les alertes `z-score` sur fenêtre de `30 minutes` dans `live_metrics` (`high` si `z ≥ 2`, `extreme` si `z ≥ 3`).
- **Batch 1 (`archive_job.py`) :** exporte `prix_crypto` vers **HDFS Silver** (`/silver/klines_1m`) en Parquet partitionné par jour (`date=YYYY-MM-DD`).
- **Batch 2 (`baseline_job.py`) :** lit HDFS `klines_1m` pour calculer la médiane et MAD normales de chaque `(actif, heure UTC)` dans Mongo `baseline_zscore` (`72` documents).
- **Batch 3 (`metrics_job.py`) :** recalcule `live_metrics` sur les périodes passées après un backfill ou une coupure.
- **Batch 4 (`silver_resample_job.py`) :** ré-échantillonne les minutes HDFS en barres `1h` (`217k`) et `1d` (`9k`) vers HDFS et MongoDB, et copie macro/news sur HDFS.
- **Batch 5 (`regime_job.py`) :** croise les barres `1d` avec FRED décalée (`+1` à `+60 j`) et moyennes mobiles `50j/200j` pour produire les régimes et probabilités historiques Gold.
- **Batch 6 (`event_study_job.py` + `q1_subsecond_job.py`) :** calcule les courbes d'impact `Q1`, `Q2` et `Q3` autour de `t = 0`.

---

# 11_3_2b_ia_finbert_chronos

Voici comment fonctionnent nos modèles d'IA et quelles données ils consomment :
- **FinBERT (`ProsusAI/finbert` sur RTX 3070) :** zéro entraînement — il fait uniquement de l'**inférence** sur les titres pas encore notés et attribue positif/neutre/négatif à nos `157 416` titres.
- **Chronos-2 LoRA :** il **ne ré-entraîne pas à chaque redémarrage** ! `smart_sync.py` ne relance `forecast_job.py` que si les prévisions ont plus de `6 heures` ou si on a changé de jour UTC (ou avec `-Analytics`). Quand il tourne, il entraîne d'abord LoRA (`200` pas) avant la coupure `dec 2024 - 14 j` pour mesurer honnêtement ses scores sur `700` jours, puis ré-entraîne jusqu'au jour actuel pour prédire `+14 jours`.
- **Quelles données en entrée ?** À `14 j` (fenêtre `260 j`, cibles `close` et `vol_z_30d`), Chronos-2 utilise `40` variables passées (`14` techniques prix, `3` états de marché, `13` séries FRED sans fuite, `7` scores FinBERT/GDELT et `3` indicateurs Bitcoin croisés) + `3` variables de calendrier futur (`jour`, `week-end`, `jour d'annonce US`). À `24 h` (zero-shot sans training), il lit uniquement les `512` dernières heures de prix + calendrier.

---

# 12_3_3_stockage_hdfs_mongo

Cette slide clarifie le rôle exact de nos deux bases pour vos collègues et le jury :
- **HDFS (`/cryptopulse/bronze`, `/silver`, `/gold`, UI `:9870`) :** conserve nos gros historiques en **Parquet compressé par colonnes** (`3 395` fichiers sains pour `906,6 Mo` sur `klines_1m` seul). C'est le lac analytique lu par les `6` jobs Spark Batch pour éviter de surcharger MongoDB avec des scans de `13 M` de lignes.
- **MongoDB (`cryptopulse`, `:27017`, `16` collections, `13 664 702` documents) :** regroupe les flux temps réel (`prix_crypto`, `live_metrics`), la presse et macro (`news_articles`, `macro_events`) et les tables finales pré-calculées (`market_regimes`, `event_studies`, `forecasts`). Streamlit interroge **uniquement MongoDB** en `< 20 ms`, sans jamais toucher à Kafka ni à HDFS.

---

# 13_4_orchestration_airflow

Ce schéma résume le DAG Airflow `cryptopulse_medallion_pipeline` (`Collecte → Ingestion → Spark → MongoDB → Visualisation`), et la répartition claire entre **Docker** et **l'hôte Windows** :
- Dans **Docker (`docker-compose.yml`)** tournent les briques cluster/infra : Zookeeper, Kafka (`:9092`), Kafka UI (`:8081`), MongoDB (`:27017`), HDFS Namenode/Datanode (`:9870`), le streaming continu `consumer-price`, les `6` conteneurs `batch-*` lancés à la demande, et le profil `airflow` (`:8080`).
- Sur **l'hôte Python (`.venv`) + RTX 3070** tournent les `3` producers, `start.ps1` + `smart_sync.py` (qui orchestre exactement la même logique de rattrapage au démarrage), FinBERT/Chronos-2 sur CUDA et Streamlit (`:8501`).

---

# 14_5_1_q3_impact_annonces

Passons aux réponses chiffrées à nos questions de recherche. Question 1 (`Q3`) : **quel est l'impact des annonces économiques américaines sur le marché ?**
À gauche, dès `t = 0 min`, le volume médian de Bitcoin bondit verticalement face aux jours normaux en pointillés gris, puis redescend vers `×2` en ~15 minutes. À droite, l'inflation (`CPI`) multiplie le pic de volume par **15,4**, les taux (`FOMC`) par **11,7** et l'emploi (`NFP`) par **11,7** contre `×4,4` un jour normal — quel que soit le régime de marché.

---

# 15_5_2_q1_reaction_seconde

Question 2 (`Q1`) : **entre Bitcoin, Ethereum et Solana, quelle crypto réagit en premier ?**
Les bougies d'une minute montrant `0 min` d'écart, `q1_subsecond_job` est descendu à la résolution **1 seconde** sur `245` annonces américaines. Le pic de corrélation tombe pile à **`0 seconde`** (`r = 0,64` BTC–ETH et `0,56` BTC–SOL) et s'annule dès ±1 s : les algorithmes d'arbitrage synchronisent les trois cryptos instantanément.

---

# 16_5_3_q2_presse_vs_prix

Question 3 (`Q2`) : **la presse anticipe-t-elle le marché ou réagit-elle après ?**
À gauche, la volatilité prix (rouge) explose à `t = 0`, tandis que le volume d'articles GDELT (bleu) grimpe ensuite. À droite, la corrélation croisée est maximale à **`+60 minutes`** (`r = 0,11`, incluant ~15 min de délai d'indexation GDELT) : la presse commente le choc après le prix.

---

# 17_5_4_ia_risque_finbert

Question 4 : **que prédit vraiment l'IA Chronos-2 (+ FinBERT) sur `700` jours jamais vus ?**
À gauche, `76,0 %` des cours réels de Bitcoin (courbe verte) restent bien dans le couloir à `80 %` (`78,7 %` ETH, `75,6 %` SOL). À droite, l'IA anticipe **`13/14` semaines agitées sur Bitcoin** (`AUC = 0,72`) contre `2/14` avec une règle simple. En revanche, sur la direction exacte à `14` jours (`58 % ± 14 %`) ou l'erreur moyenne (`MAE`), elle ne bat pas le maintien du prix : son apport concret porte sur la gestion du risque.

---

# 18_5_5_interface_conclusion

Pour conclure, Streamlit (`:8501`) restitue tout cela sans jargon dans trois onglets (`Market Today`, `History & AI Forecast`, `Economy & News Impact`).
Ce projet rassemble ainsi une vraie architecture Big Data maîtrisée (Kafka `3` topics, Spark Streaming + `6` jobs Batch, HDFS Parquet Médaillon, MongoDB `16` collections et Airflow) et apporte des réponses rigoureuses, sans biais et transparentes aux questions sur les marchés crypto, la macroéconomie et l'actualité. Merci de votre attention !
