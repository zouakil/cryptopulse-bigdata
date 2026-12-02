# CryptoPulse — Plateforme Big Data & IA d'Analyse des Marchés Crypto

## 1. CONTEXTE GÉNÉRAL DU PROJET

### 1.1 Problématique
- Contexte : Marché des crypto-actifs (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) coté en continu 24h/24 et 7j/7, extrêmement volatil et exposé simultanément aux annonces macroéconomiques américaines (`CPI`, `PCE`, `PPI`, `NFP`, décisions `FOMC`) et aux cycles d'actualité financière mondiale.
- Problème à résoudre : Comment collecter, nettoyer, unifier et analyser en temps réel et en différé des flux massifs hétérogènes (cours minute/seconde, séries macroéconomiques décalées et articles de presse) afin de mesurer objectivement les réactions du marché et d'anticiper les périodes de turbulence sans biais analytique ni jargon illisible pour un utilisateur final ?
- Difficultés de la situation actuelle :
  1. Hétérogénéité et volumétrie : coexistence de flux temps réel WebSocket (`1m`/`1s`), de publications macro mensuelles et de centaines de milliers de titres non structurés (`13+ millions` de bougies, `157 000+` articles).
  2. Biais et erreurs classiques : fuite temporelle d'information future (*lookahead bias*) sur les séries macro publiées avec retard (CPI, M2), faux positifs lexicaux dans les actualités (ex. *"Solana Beach"*), et masquage des réactions sous la seconde dans les bougies 1 minute.
  3. Complexité des modèles ML bruts : modèles éclatés sans point de comparaison naïf ni interprétabilité simple pour un décideur non expert.

### 1.2 Solution proposée
- Solution envisagée : Architecture Big Data **Lambda / Médaillon (`Bronze → Silver → Gold`)** baptisée **CryptoPulse**, combinant ingestion événementielle, traitement distribué Spark, stockage hybride HDFS/MongoDB, orchestration et tableau de bord interactif simple.
- Réponse à la problématique : Rattrapage automatique de toute période d'arrêt hors ligne au lancement (`start.ps1` + `smart_sync.py`), unification canonique des actifs, décalage strict des publications macro FRED (`+1j` à `+60j`), notation de sentiment NLP GPU (`FinBERT`) et modèle prédictif unique (`Chronos-2` LoRA) validé avec intervalle d'exclusion de 14 jours face à une référence naïve.
- Objectifs du projet :
  1. Suivre en temps réel la santé du marché (tendance, zone annuelle, pics d'activité) et actualités notées.
  2. Quantifier rigoureusement les 3 questions de recherche marché : ordre de réaction BTC/ETH/SOL (`Q1` 1s & 1m), timing presse vs volatilité (`Q2` 15m), et amplitude des chocs macro US (`Q3`).
  3. Quantifier les fourchettes de prix et alertes précoces de turbulence sur horizon court/moyen terme (`24h` / `14j`).
- Données collectées et provenance :
  - Cours et volumes Spot : **Binance** (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `2017-08` à `2026-12`).
  - Indicateurs et calendrier macro US : **FRED API** (`18` séries) + calendrier **Federal Reserve (FOMC)**.
  - Actualités mondiales : **GDELT 2.0 GKG** (`15 min`) + inférence locale **FinBERT**.

### 1.3 Architecture de la solution
- Architecture globale en 5 couches reliées de bout en bout :
  1. **Sources de données** : API REST/WebSocket Binance, archives CSV/ZIP Binance, FRED API, scraping FOMC Federal Reserve, flux ZIP GDELT 2.0 GKG.
  2. **Collecte & Ingestion** : Producteurs Python (`binance_producer.py`, `fred_producer.py`, `gdelt_producer.py`) + rattrapage `catch_up.py` alimentant **Apache Kafka** (topics `price`, `news`, `annonces`).
  3. **Traitement distribué & ML GPU** : **Apache Spark** Structured Streaming (`consumer_price.py`) + 6 jobs Spark Batch (`archive`, `baseline`, `metrics`, `silver_resample`, `regime`, `event_study`), étude micro-seconde `q1_subsecond_job.py`, NLP GPU `finbert_sentiment.py` et prévision unifiée GPU `Chronos-2 LoRA` (`forecast_job.py`).
  4. **Stockage & Orchestration** : **HDFS** (`/cryptopulse/bronze`, `/cryptopulse/silver`, `/cryptopulse/gold` en Parquet), **MongoDB** (`16` collections indexées), orchestration par **Apache Airflow** (`cryptopulse_medallion_pipeline`) et automatisation locale (`start.ps1`).
  5. **Visualisation** : Application web **Streamlit** (`http://localhost:8501`) en 3 onglets simples (`Market Today`, `History & AI Forecast`, `Economy & News Impact`).

## 2. COLLECTE DES DONNÉES

### 2.1 Sources de données
- **API :**
  - *Binance Spot WebSocket & REST API* : clôtures `1m` en direct (`wss://stream.binance.com`) et klines REST `/api/v3/klines` en résolutions `1m` et `1s`.
  - *FRED API* (`api.stlouisfed.org`) : `18` séries économiques (`CPIAUCSL`, `CPILFESL`, `PCEPI`, `PCEPILFE`, `PPIACO`, `PAYEMS`, `UNRATE`, `DFEDTARU`, `DFEDTARL`, `DFF`, `DGS10`, `DGS2`, `T10Y2Y`, `VIXCLS`, `DTWEXBGS`, `BAMLH0A0HYM2`, `WALCL`, `M2SL`) + dates officielles `release/dates`.
  - *GDELT 2.0 GKG* (`lastupdate.txt` + archives 15 min ZIP).
- **Web Scraping :** Scraping HTML du calendrier officiel des réunions de la Réserve fédérale américaine (`federalreserve.gov`) via **BeautifulSoup4** pour extraire les dates exactes `FOMC` (`14:00 America/New_York`).
- **Fichiers CSV :** Archives mensuelles et journalières **CSV/ZIP** publiées par `data.binance.vision` (`1m` depuis août 2017, `13,07 M` bougies) et fichiers tabulés TSV GDELT 2.0 dans les ZIP GKG.
- **Autres sources pertinentes :** Flux temps réel WebSocket continu et sauvegardes JSON/Parquet sur la couche Bronze locale (`data/bronze/`) et HDFS.

### 2.2 Préparation des données
- **Nettoyage :** Filtrage des lignes GDELT malformées (`< 16` colonnes), suppression du bruit `<PAGE_LINKS>` et extraction propre de `<PAGE_TITLE>`, échappement HTML/UTF-8.
- **Suppression des doublons :** Index uniques MongoDB (`uniq_symbol_open_time`, `uniq_news_url`, `uniq_macro_event`, `uniq_forecast_key`) et dédoublonnage Spark (`dropDuplicates`).
- **Gestion des données manquantes :** Détection automatique des trous horaires/journaliers par `catch_up.py` (comblement via CSV Binance ou replay Kafka), forward-fill strictement causal sur les séries macro et réindexation dense (`asfreq('D'/'h')`).
- **Normalisation :** Conversion unifiée des fuseaux horaires en **UTC** (gestion heure d'été NY `ZoneInfo`), décalage strict des dates de publication FRED (`+1j` marché US, `+2j` `WALCL`, `+45j` `CPI`/`PPI`, `+60j` `PCE`/`M2`), et standardisation par `z-score` glissant `30j`.
- **Préparation du schéma des données (avec champs du modèle du professeur) :**
  - Exemple obligatoire de base : **`product_id`**, **`price`**, **`date_price`**.
  - Adaptation à CryptoPulse : `product_id` (ex. `"BTCUSDT"` unifié depuis `"bitcoin"` / `"btc"`), `price` (prix de clôture USD/USDT `float64`, ex. `59493.98`), `date_price` (horodatage UTC ISO-8601 `open_time`, ex. `"2026-12-02T20:21:00Z"`), complétés selon les collections par `volume`, `quote_volume`, `finbert_score` et `market_health`.

### 2.3 Ingestion des données
- **Rôle d'Apache Kafka (`confluentinc/cp-kafka:7.6.1`) :** Bus de messages distribué et tampon de tolérance aux pannes (`acks=all`, idempotence activée).
- **Organisation par topics Kafka :**
  - Topic **`price`** (`3` partitions, clé = `symbol`) : bougies `1m` Binance temps réel et rejeu de rattrapage.
  - Topic **`news`** (`1` partition, clé = `query_group`) : agrégats GDELT GKG 15 min (`crypto_reaction`, `macro_anticipation`).
  - Topic **`annonces`** (`1` partition, clé = `event_type`) : publications macroéconomiques FRED & FOMC.
- **Transfert vers les systèmes de stockage :** Le job Spark Structured Streaming **`consumer_price.py`** (déclenchement toutes les `10s`, checkpoint `/checkpoints/price`) lit `price`, dédoublonne, calcule les métriques temps réel et écrit dans **MongoDB** (`prix_crypto`, `live_metrics`), puis `batch-archive` archive vers **HDFS Parquet**. *(Transparence : `news` et `annonces` sont également persistés en parallèle vers MongoDB par leurs producteurs ; des consommateurs Spark dédiés supplémentaires sur ces deux topics restent configurables selon l'évolution souhaitée.)*

## 3. ANALYSE DES DONNÉES

### 3.1 Unification des produits et élimination des références
- **Problème d'identification multi-sources :** Les actifs crypto apparaissent sous des identifiants techniques sur Binance (`btcusdt`, `ETHUSDT`), mais sous des termes variés dans GDELT (`Bitcoin`, `BTC`, `spot-bitcoin`, `econ_bitcoin`, `Ethereum`, `Ether`, `Solana`).
- **Reprise du principe et de l'exemple du professeur (`Dell XPS 9000` et `Dell XPS 2000`) :**
  - Sur un jeu de données multi-sources, des libellés différents ou proches comme **`Dell XPS 9000`** et **`Dell XPS 2000`** imposent des règles métier explicites pour unifier les variantes d'un même produit sans fusionner à tort des références distinctes, tout en éliminant les références erronées ou hors catalogue.
  - **Application concrète dans CryptoPulse (`COIN_PATTERNS`, `silver_resample_job.py`, `shared.py`) :**
    - Unification canonique vers `BTCUSDT` (`\b(bitcoin|btc)\b|spot-bitcoin|econ_bitcoin`), `ETHUSDT` (`\b(ethereum|ether)\b|spot-ether`), `SOLUSDT`.
    - Élimination explicite des faux positifs : exclusion de la ville californienne **`"Solana Beach"`** par lookahead négatif (`\bsolana\b(?!\s+beach)`), bornes lexicales strictes (`\bether\b` ne capture plus `"together"`/`"whether"`), exclusion du bruit `<PAGE_LINKS>` et rejet de tout symbole absent des 3 références suivies.

### 3.2 Intégration et agrégation des données (Spark & Modèles IA)
- **Intégration multi-sources :** Jointure sous Spark (`regime_job.py`, `event_study_job.py`) des séries `1d`/`1h`/`1m` (`HDFS`) avec les `533` chocs macro (`macro_events`), les `18` séries FRED décalées sans fuite, et les sentiments quotidiens **FinBERT** + GDELT.
- **Transformations & Regroupements :** Agrégation horaire (`217 984` barres `1h`) et journalière (`9 095` barres `1d`), fenêtres glissantes (`30j`, `50j`, `200j`, `365j`) et alignements autour de `T0` (`Q1` à `1s` et `1m`, `Q2` en tranches `15m`, `Q3` par régime `Bull/Bear/Sideways`).
- **Agrégations analytiques & Prévision IA :**
  - Calcul des probabilités conditionnelles par couple `(symbole, santé, zone)` avec comptage des fenêtres indépendantes de 30 j (`n_indep_30d`) et marge `±95 %`.
  - Notation **FinBERT GPU** (`ProsusAI/finbert`) de `157 353` titres (`news_sentiment_daily`).
  - Entraînement & évaluation d'un modèle unique **`Chronos-2 LoRA`** multivarié (`amazon/chronos-2`, apprentissage croisé BTC/ETH/SOL, cibles `close` & `vol_z_30d`) avec **embargo strict de 14 jours** entre entraînement (`<= 2024-12-18`) et test (`50` fenêtres non chevauchantes de 14 j = `700` jours non vus).

### 3.3 Stockage des résultats (MongoDB & HDFS)
- **Système de stockage MongoDB (`cryptopulse`) :** `16` collections spécialisées, `13,66 M+` documents, index composites uniques garantissant l'idempotence :
  - *Temps réel & Historique Prix :* `prix_crypto` (`13 076 920`), `prix_crypto_1h` (`217 984`), `prix_crypto_1d` (`9 095`), `live_metrics` (`140 025`), `baseline_zscore` (`72`).
  - *Macro & Presse NLP :* `macro_events` (`533`), `macro_daily` (`3 989`), `news_articles` (`157 353`), `news_sentiment_daily` (`1 937`), `news_timeline` (`22 106`).
  - *Résultats Gold & Prévisions :* `market_regimes` (`9 095`), `valuation_odds` (`75`), `event_studies` (`24 091`), `event_studies_1s` (`1 005`), `forecasts` (`6` documents unifiés Chronos-2).
- **Lac de données HDFS :** `/cryptopulse/silver/klines_1m` (`3 395` fichiers Parquet sains `HEALTHY`, `906,6 Mo`) + exports Gold JSON (`data/gold/`).

## 4. ORCHESTRATION AVEC AIRFLOW
- **Automatisation par DAG Apache Airflow (`airflow/dags/cryptopulse_dag.py`) :** DAG `cryptopulse_medallion_pipeline` planifié toutes les `6 heures` (`schedule_interval="0 */6 * * *"`), conteneur dédié `airflow` exposé sur le port `8080` (`docker-compose.yml`, profil `airflow`).
- **Enchaînement exact conforme à la logique du professeur (`Collecte → Ingestion → Spark → MongoDB (agrégation) → Visualisation`) :**
  1. **Collecte :** `catch_up_candles` → `[macro_fred_sync, gdelt_news_sync]` → `finbert_gpu_sentiment` & `q1_subsecond_study`.
  2. **Ingestion :** Bus **Kafka** (`price`, `news`, `annonces`) + consommateur streaming continu `consumer-price`.
  3. **Spark :** `spark_silver_archive` → `spark_silver_resample` → `spark_gold_regimes` → `spark_gold_event_studies`.
  4. **MongoDB (agrégation & IA) :** `gpu_chronos2_lora_forecast` (`Chronos-2 LoRA` + agrégations Gold dans MongoDB) → `record_sync_checkpoint`.
  5. **Visualisation :** Interface utilisateur **Streamlit** (`http://localhost:8501`).
- **État opérationnel honnête :** Le DAG et le service Docker `airflow` sont présents et validés ; pour une expérience bureau « 1-clic » sous Windows sans serveur Airflow permanent, `start.ps1` + `smart_sync.py` exécutent automatiquement l'enchaînement équivalent avant d'ouvrir le dashboard.

## 5. RÉSULTATS
- **Résultats Q1 (`event_studies_1s`, 245 chocs US, résolution 1 seconde) :** Pic de corrélation croisée net à **`lag = 0s`** (`r = 0,638` BTC–ETH ; `r = 0,557` BTC–SOL) et sursaut médian des volumes dès **`0s`** → réévaluation simultanée par arbitrage algorithmique.
- **Résultats Q2 & Q3 (`event_studies`) :** Les volumes explosent instantanément à `t = 0 min` sur annonces `CPI` / `FOMC` / `NFP`, alors que les pics d'articles GDELT suivent avec `+45` à `+60` minutes (incluant `~15 min` de délai de traitement du flux GDELT).
- **Résultats FinBERT GPU :** `157 353 / 157 353` titres notés (`34 114` positifs, `81 652` neutres, `41 587` négatifs) intégrés dans le modèle prédictif.
- **Résultats IA unifiée `Chronos-2 LoRA` (embargo 14 j, `50` fenêtres non chevauchantes = `700` jours non vus, zéro fuite FRED) :**
  - **Calibration des couloirs à 80 % :** **`76,0 %` (BTC)**, **`78,7 %` (ETH)**, **`75,6 %` (SOL)** — excellente fiabilité de l'incertitude (et `74,6 %–77,9 %` sur 24h).
  - **Anticipation précoce des turbulences (vs référence naïve) :** **`13/14` semaines agitées détectées** sur BTC (`AUC = 0,7183`, vs `2/14` naïf, `20` fausses alertes), **`9/15`** sur ETH (`AUC = 0,6019`), **`11/13`** sur SOL (`AUC = 0,5884`).
  - **Limites scientifiques assumées :** Sur l'horizon 14 jours, la direction binaire brute (`58 %` BTC, `52 %` ETH, `44 %` SOL avec marge `±14 %`) et l'erreur moyenne en dollars (`MAE -2,0 %` à `-5,3 %` vs maintien plat) montrent que le prix spot reste proche d'une marche aléatoire.
- **Interface finale & Conclusion :** Dashboard simple en 3 onglets (*Market Today*, *History & AI Forecast*, *Economy & News Impact*) validé sans erreur (`AppTest`, `HTTP 200`), répondant pleinement à la problématique grâce à un pipeline fiable, non biaisé et transparent pour l'utilisateur final.
