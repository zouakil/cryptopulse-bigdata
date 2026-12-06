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

# 07_2_2a_binance_brut_propre

Voici le passage exact de la donnée brute Binance vers une bougie 1 minute propre et exploitable :
- **Donnée brute :** le WebSocket Binance envoie une mise à jour JSON toutes les `~2 s` tant que la bougie est ouverte (`k["x"] == False`), avec des prix encodés en texte et des timestamps en millisecondes epoch ; les archives CSV mensuelles `data.binance.vision` arrivent quant à elles sans en-tête en `12` colonnes, avec des trous éventuels lors d'un arrêt PC.
- **Transformation :** on ignore tous les ticks intermédiaires pour ne garder que la bougie clôturée (`k["x"] == True`), on rejette tout prix `open ≤ 0`, on caste les chaînes OHLCV en `float64`, on convertit l'epoch ms en date UTC ISO (`date_price`), et `catch_up.py` comble automatiquement les trous avant dédoublonnage strict sur `(symbol, open_time)` et `dropDuplicates` Spark.
- **Sortie propre :** on obtient le schéma unifié (`product_id`, `price`, `date_price`) enrichi du volume et des rendements (`ret_1m`), poussé dans le topic Kafka `price`, MongoDB `prix_crypto` (`13,07 M` docs) et HDFS Parquet `/silver/klines_1m`. Pour la question `Q1`, `q1_subsecond_job` interroge en plus `REST /api/v3/klines?interval=1s` sur `245` annonces.

---

# 08_2_2b_fred_fomc_brut_propre

Voici comment les données macroéconomiques américaines (FRED et réunions FOMC) passent de l'état brut à un signal fiable sans biais du futur :
- **Donnée brute :** l'API FRED renvoie `18` séries JSON où les jours fériés et week-ends valent littéralement `"."`, et où la date d'observation (ex. mois M) précède souvent de 15 à 45 jours la date réelle de publication ; parallèlement, la page HTML de `federalreserve.gov` liste les réunions FOMC en texte anglais à l'heure locale de New York (`14:00 EDT / EST`).
- **Transformation :** on archive d'abord le JSON brut sur disque et HDFS Bronze puis on écarte les `"."` en convertissant `value` en `float64` ; ensuite `BeautifulSoup4` extrait les dates FOMC et `ZoneInfo("America/New_York")` convertit exactement chaque communiqué en `t0_utc` (avec `delta` / surprise) ; enfin, chaque série FRED est décalée vers le futur selon son vrai délai de parution (`+1 j` taux/VIX, `+2 j` WALCL, `+45 j` CPI, `+60 j` PCE/M2) puis prolongée en forward-fill uniquement vers l'avant.
- **Sortie propre :** `533` événements US horodatés à la seconde UTC et `18` séries journalières anti-fuite stockés dans Kafka `annonces`, MongoDB (`macro_events`, `macro_daily`) et HDFS.

---

# 09_2_2c_gdelt_brut_propre

Voici le traitement exact appliqué aux archives de presse mondiales GDELT 2.0 :
- **Donnée brute :** toutes les `15 minutes`, GDELT publie un fichier `.gkg.csv.zip` contenant un TSV de `27` colonnes sans en-tête (parfois tronqué à moins de `16` colonnes), dont le champ XML mélange le vrai titre `<PAGE_TITLE>` et des balises `<PAGE_LINKS>` remplies d'URL trompeuses ; de plus, son score natif `V2Tone` est purement lexical et trop généraliste pour la finance.
- **Transformation :** on rejette toute ligne incomplète (`< 16` colonnes), on ignore totalement `<PAGE_LINKS>` pour ne décoder que `<PAGE_TITLE>` en UTF-8, on dédoublonne par index unique sur `url` puis on regroupe par tranches de `15 minutes` UTC (`crypto_reaction` et `macro_anticipation`) ; enfin le modèle `ProsusAI/finbert` sur RTX 3070 (`batch 256`) note chaque titre propre.
- **Sortie propre :** `157 416` titres nettoyés avec leurs scores FinBERT (`[-1, +1]`), poussés dans le topic Kafka `news`, MongoDB (`news_articles`, `news_timeline`) et HDFS, avant de converger avec les autres sources vers Kafka (diapo 10) et l'unification Spark (diapo 11).

---

# 10_2_3_ingestion_kafka

Côté Kafka (`cp-kafka:7.6.1`, rétention `168 heures` soit 7 jours, `acks=all`), il y a un point essentiel à bien expliquer au jury : nous avons **3 producers** et **3 topics**, mais **`1` seul consumer Spark Streaming continu (`consumer_price.py`)** !
- Le producer **Binance** publie chaque minute dans le topic `price` (`3` partitions avec **clé = `symbol`** pour garder les bougies d'une même crypto strictement dans l'ordre chronologique). Ce sont exactement ces **messages JSON de bougies d'1 minute** (visibles en bas à gauche) qui sont lus toutes les `10 s` par `consumer_price.py` vers MongoDB `prix_crypto` et `live_metrics`.
- Pour les topics `annonces` (`fred_producer`, toutes les `3600 s`) et `news` (`gdelt_producer`, toutes les `900 s`), comme la fréquence est beaucoup plus faible, les producers publient dans Kafka tout en écrivant aussi directement dans MongoDB — il est donc inutile d'avoir 2 consumers Spark Streaming permanents supplémentaires, même si l'architecture permet d'en brancher à tout moment.

---

# 11_3_1_unification_crypto

Avant toute jointure analytique dans Apache Spark, l'étape 3.1 unifie les identifiants entre la bourse (Binance) et le texte libre (presse GDELT / macro) selon trois règles strictes :
1. **Unification canonique :** toutes les mentions textuelles équivalentes (`"bitcoin"`, `"BTC"`, `"spot-bitcoin"`, `"econ_bitcoin"`, `"ether"`, `"ethereum"`, `"solana"`) sont ramenées vers nos identifiants normalisés `BTCUSDT`, `ETHUSDT` et `SOLUSDT`.
2. **Séparation stricte :** chaque actif reste rigoureusement isolé de ses voisins (`BTCUSDT` ≠ `ETHUSDT` ≠ `SOLUSDT`) et des annonces macroéconomiques américaines pour éviter tout mélange dans les séries temporelles et les z-scores.
3. **Élimination du bruit :** des regex avec lookahead négatif rejettent des pièges réels comme la ville californienne `"Solana Beach"` ou les mots anglais contenant `"ether"` (`"together"`, `"whether"`), en plus des liens `<PAGE_LINKS>` et des cryptos hors périmètre.

---

# 12_3_2a_spark_jobs_simple

Cette diapositive résume de façon simple l'objectif principal de chaque brique Apache Spark dans le pipeline :
- **`consumer_price` (Streaming `10s`) :** lire les bougies 1 min publiées dans le topic Kafka `price`, les enregistrer en base et déclencher les alertes d'activité anormale en direct.
- **`1. archive_job` (Batch) :** exporter l'historique des bougies 1 min depuis MongoDB vers HDFS au format Parquet compressé.
- **`2. baseline_job` (Batch) :** calculer le niveau d'activité habituel (« normal ») par crypto et par heure UTC afin de calibrer les alertes temps réel.
- **`3. metrics_job` (Batch) :** recalculer les alertes sur les périodes passées après un arrêt machine ou un rattrapage d'archives.
- **`4. silver_resample_job` (Batch) :** agréger les bougies 1 min en bougies `1 heure` et `1 jour`, et synchroniser les tables macro et presse sur HDFS.
- **`5. regime_job` (Batch) :** croiser les cours journaliers et les séries macro décalées pour classifier l'état du marché (Bull / Bear).
- **`6. event_study_job` (`+ q1_1s`, Batch) :** mesurer la réaction exacte des prix et de la presse autour des annonces américaines pour répondre aux questions `Q1`, `Q2` et `Q3`.

---

# 13_3_2b_ia_finbert_chronos

Voici comment fonctionnent nos modèles d'IA et quelles données ils consomment :
- **FinBERT (`ProsusAI/finbert` sur RTX 3070) :** zéro entraînement — il fait uniquement de l'**inférence** sur les titres pas encore notés et attribue positif/neutre/négatif à nos `157 416` titres.
- **Chronos-2 LoRA :** il **ne ré-entraîne pas à chaque redémarrage** ! `smart_sync.py` ne relance `forecast_job.py` que si les prévisions ont plus de `6 heures` ou si on a changé de jour UTC (ou avec `-Analytics`). Quand il tourne, il entraîne d'abord LoRA (`200` pas) avant la coupure `dec 2024 - 14 j` pour mesurer honnêtement ses scores sur `700` jours, puis ré-entraîne jusqu'au jour actuel pour prédire `+14 jours`.
- **Quelles données en entrée ?** À `14 j` (fenêtre `260 j`, cibles `close` et `vol_z_30d`), Chronos-2 utilise `40` variables passées (`14` techniques prix, `3` états de marché, `13` séries FRED sans fuite, `7` scores FinBERT/GDELT et `3` indicateurs Bitcoin croisés) + `3` variables de calendrier futur (`jour`, `week-end`, `jour d'annonce US`). À `24 h` (zero-shot sans training), il lit uniquement les `512` dernières heures de prix + calendrier.

---

# 14_3_3_stockage_hdfs_mongo

Cette slide clarifie le rôle exact de nos deux bases pour vos collègues et le jury :
- **HDFS (`/cryptopulse/bronze`, `/silver`, `/gold`, UI `:9870`) :** conserve nos gros historiques en **Parquet compressé par colonnes** (`3 395` fichiers sains pour `906,6 Mo` sur `klines_1m` seul). C'est le lac analytique lu par les `6` jobs Spark Batch pour éviter de surcharger MongoDB avec des scans de `13 M` de lignes.
- **MongoDB (`cryptopulse`, `:27017`, `16` collections, `13 664 702` documents) :** regroupe les flux temps réel (`prix_crypto`, `live_metrics`), la presse et macro (`news_articles`, `macro_events`) et les tables finales pré-calculées (`market_regimes`, `event_studies`, `forecasts`). Streamlit interroge **uniquement MongoDB** en `< 20 ms`, sans jamais toucher à Kafka ni à HDFS.

---

# 15_4_orchestration_airflow

Ce schéma résume le DAG Airflow `cryptopulse_medallion_pipeline` (`Collecte → Ingestion → Spark → MongoDB → Visualisation`), et la répartition claire entre **Docker** et **l'hôte Windows** :
- Dans **Docker (`docker-compose.yml`)** tournent les briques cluster/infra : Zookeeper, Kafka (`:9092`), Kafka UI (`:8081`), MongoDB (`:27017`), HDFS Namenode/Datanode (`:9870`), le streaming continu `consumer-price`, les `6` conteneurs `batch-*` lancés à la demande, et le profil `airflow` (`:8080`).
- Sur **l'hôte Python (`.venv`) + RTX 3070** tournent les `3` producers, `start.ps1` + `smart_sync.py` (qui orchestre exactement la même logique de rattrapage au démarrage), FinBERT/Chronos-2 sur CUDA et Streamlit (`:8501`).

---

# 16_5_1_q3_impact_annonces

Passons aux réponses chiffrées à nos questions de recherche. Question 1 (`Q3`) : **quel est l'impact des annonces économiques américaines sur le marché ?**
À gauche, dès `t = 0 min`, le volume médian de Bitcoin bondit verticalement face aux jours normaux en pointillés gris, puis redescend vers `×2` en ~15 minutes. À droite, l'inflation (`CPI`) multiplie le pic de volume par **15,4**, les taux (`FOMC`) par **11,7** et l'emploi (`NFP`) par **11,7** contre `×4,4` un jour normal — quel que soit le régime de marché.

---

# 17_5_2_q1_reaction_seconde

Question 2 (`Q1`) : **entre Bitcoin, Ethereum et Solana, quelle crypto réagit en premier ?**
Les bougies d'une minute montrant `0 min` d'écart, `q1_subsecond_job` est descendu à la résolution **1 seconde** sur `245` annonces américaines. Le pic de corrélation tombe pile à **`0 seconde`** (`r = 0,64` BTC–ETH et `0,56` BTC–SOL) et s'annule dès ±1 s : les algorithmes d'arbitrage synchronisent les trois cryptos instantanément.

---

# 18_5_3_q2_presse_vs_prix

Question 3 (`Q2`) : **la presse anticipe-t-elle le marché ou réagit-elle après ?**
À gauche, la volatilité prix (rouge) explose à `t = 0`, tandis que le volume d'articles GDELT (bleu) grimpe ensuite. À droite, la corrélation croisée est maximale à **`+60 minutes`** (`r = 0,11`, incluant ~15 min de délai d'indexation GDELT) : la presse commente le choc après le prix.

---

# 19_5_4_ia_risque_finbert

Question 4 : **que prédit vraiment l'IA Chronos-2 (+ FinBERT) sur `700` jours jamais vus ?**
À gauche, `76,0 %` des cours réels de Bitcoin (courbe verte) restent bien dans le couloir à `80 %` (`78,7 %` ETH, `75,6 %` SOL). À droite, l'IA anticipe **`13/14` semaines agitées sur Bitcoin** (`AUC = 0,72`) contre `2/14` avec une règle simple. En revanche, sur la direction exacte à `14` jours (`58 % ± 14 %`) ou l'erreur moyenne (`MAE`), elle ne bat pas le maintien du prix : son apport concret porte sur la gestion du risque.

---

# 20_5_5_interface_conclusion

Pour conclure, Streamlit (`:8501`) restitue tout cela sans jargon dans trois onglets (`Market Today`, `History & AI Forecast`, `Economy & News Impact`).
Ce projet rassemble ainsi une vraie architecture Big Data maîtrisée (Kafka `3` topics, Spark Streaming + `6` jobs Batch, HDFS Parquet Médaillon, MongoDB `16` collections et Airflow) et apporte des réponses rigoureuses, sans biais et transparentes aux questions sur les marchés crypto, la macroéconomie et l'actualité. Merci de votre attention !
