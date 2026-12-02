# 01_couverture

**Accroche orale :**
Bonjour à tous. Aujourd'hui je vous présente **CryptoPulse**, une plateforme Big Data et d'intelligence artificielle que nous avons conçue de bout en bout pour analyser les marchés des crypto-actifs (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) en croisant trois mondes : les prix en temps réel, les annonces macroéconomiques américaines et la presse mondiale.

**Points clés à souligner :**
- L'architecture repose sur un pipeline **Médaillon (`Bronze → Silver → Gold`)** alimentant `13,66 millions` de documents MongoDB et un lac HDFS Parquet de `906,6 Mo`.
- Elle intègre deux modèles exécutés localement sur GPU : **FinBERT** (`157 416` titres financiers notés) et un modèle prédictif unique **Chronos-2 LoRA**, validé strictement sur `700 jours` hors échantillon après un embargo de `14 jours`.

**Transition :**
Voici le plan exact que nous allons suivre, conforme aux cinq grandes étapes du projet.

---

# 02_plan

**À dire à l'oral :**
Notre présentation suit strictement les cinq parties attendues :
1. Le contexte général : pourquoi analyser la crypto est complexe et quelle architecture répond au problème.
2. La collecte des données : sources hétérogènes, préparation, schéma standardisé et ingestion distribuée sous Kafka.
3. L'analyse sous Spark et le stockage MongoDB/HDFS, incluant l'unification stricte des références.
4. L'orchestration via Apache Airflow et son déclenchement automatisé.
5. Enfin, les résultats chiffrés issus directement de la base et les limites scientifiques assumées.

---

# 03_1_1_problematique

**À dire à l'oral :**
Contrairement aux actions traditionnelles, le marché crypto cote 24h/24 et 7j/7 et réagit instantanément aux indicateurs macroéconomiques américains (inflation CPI, taux de la Fed FOMC, emploi NFP) et à la presse internationale.

**Les trois difficultés réelles que nous devions résoudre :**
- **Premièrement, le volume et la discontinuité :** plus de `13 millions` de bougies minute cohabitent avec `18` séries macroéconomiques mensuelles/hebdomadaires et plus de `157 000` dépêches GDELT. De plus, un ordinateur de travail s'éteint : si on ne rattrape pas les coupures automatiquement, la base devient incomplète.
- **Deuxièmement, les biais cachés :** beaucoup de modèles semblent performants parce qu'ils alignent une série macro comme le CPI sur le mois observé plutôt que sur la date réelle de publication — le modèle lit alors le futur (*lookahead bias*). Côté texte, des mots ambigus comme *"Solana Beach"* ou *"together"* polluent l'analyse.
- **Troisièmement, la complexité pour l'utilisateur final :** empiler plusieurs modèles avec des matrices de confusion techniques est incompréhensible pour un non-spécialiste.

---

# 04_1_2_solution_proposee

**À dire à l'oral :**
Pour résoudre ces trois verrous, CryptoPulse met en œuvre une architecture **Lambda / Médaillon** complète :
- Au démarrage (`start.ps1` et `smart_sync.py`), le système détecte les périodes hors ligne et comble automatiquement tous les trous avant d'ouvrir l'interface.
- Chaque donnée est unifiée en UTC, les séries FRED sont décalées de leur délai réel de publication (`+1 j` à `+60 j`), et nous n'utilisons qu'un seul modèle prédictif unifié (**Chronos-2 LoRA**) enrichi par le sentiment local **FinBERT**.
- Côté provenance : les cours viennent de **Binance** (`2017-08` à `2026-12`), la macroéconomie vient de la **FRED API** et du site officiel de la **Fed**, et l'actualité vient de **GDELT 2.0 GKG**.

---

# 05_1_3_architecture_schema

**À dire à l'oral (expliquer de gauche à droite) :**
Ce schéma résume la circulation complète de nos données en cinq couches :
1. **Sources :** Binance en temps réel (`WebSocket`) et archives (`CSV`), l'API FRED + scraping FOMC, et GDELT toutes les `15 minutes`.
2. **Collecte & Kafka :** nos producteurs Python envoient les événements sur trois topics **Apache Kafka** (`price`, `news`, `annonces`), garantissant zéro perte grâce au tampon `acks=all`.
3. **Traitement Spark & IA GPU :** Spark Structured Streaming (`consumer_price.py`) traite les bougies toutes les `10 secondes` pour le direct, tandis que `6` jobs Spark Batch construisent les couches Silver et Gold, complétés sur GPU RTX 3070 par FinBERT et Chronos-2 LoRA.
4. **Stockage & Orchestration :** les historiques immuables vont en Parquet sur **HDFS** (`906,6 Mo`), les résultats rapides vont dans **MongoDB** (`16` collections), orchestrés par un DAG **Airflow**.
5. **Visualisation :** le tout alimente l'application **Streamlit** en trois onglets simples.

---

# 06_2_1_sources_donnees

**À dire à l'oral :**
Nous utilisons exactement les quatre types de collecte demandés dans l'architecture du cours :
- **API :** WebSocket Binance `1m` en direct, API REST Binance en résolutions `1m` et `1s` (indispensable pour notre question `Q1`), l'API **FRED** pour `18` indicateurs économiques et leurs dates officielles de publication, et le point d'accès temps réel GDELT (`15 min`).
- **Web Scraping :** notre script `fred_producer.py` parse directement les pages HTML de `federalreserve.gov` via **BeautifulSoup4** afin d'extraire les dates et heures exactes des communiqués **FOMC** (`14:00` heure de New York).
- **Fichiers CSV :** les archives officielles `data.binance.vision` nous ont permis de reconstruire l'historique `1m` depuis août 2017 (`13,07 millions` de bougies), et GDELT fournit ses lots sous forme tabulée TSV compressée.
- **Autres sources pertinentes :** la couche tampon **Bronze** en JSON/Parquet et notre référentiel consolidé de `533` chocs macroéconomiques US servent de socle réplicable.

---

# 07_2_2_preparation_schema

**À dire à l'oral :**
Avant toute analyse, la donnée brute passe par quatre étapes de préparation :
1. **Nettoyage :** rejet des lignes GDELT malformées (`< 16` colonnes), suppression des URL bruitées `<PAGE_LINKS>` et extraction propre des titres `<PAGE_TITLE>`.
2. **Dédoublonnage :** garanti à la fois par `dropDuplicates` sous Spark et par des index composites uniques côté MongoDB (`uniq_symbol_open_time`, `uniq_news_url`).
3. **Données manquantes :** `catch_up.py` repère automatiquement les trous horaires ou journaliers pour rejouer les bougies manquantes, tandis que les séries macro utilisent un remplissage strictement causal.
4. **Normalisation :** tout est converti en UTC, et chaque série FRED est décalée de son vrai délai légal de publication (`+45 j` pour le CPI, `+60 j` pour le PCE/M2).

**Schéma cible :**
Comme demandé, le schéma conserve explicitement `product_id` (mappé au symbole unifié `"BTCUSDT"`), `price` (prix de clôture numérique `59493.98`) et `date_price` (horodatage UTC ISO `"2026-12-02T20:21:00Z"`), enrichis ensuite par le volume et les scores NLP/régime.

---

# 08_2_3_ingestion_kafka

**À dire à l'oral :**
Apache Kafka (`cp-kafka:7.6.1`) joue le rôle de colonne vertébrale de l'ingestion, configuré en `acks=all` avec idempotence pour éviter tout doublon réseau.

**Organisation des 3 topics :**
- `price` (`3` partitions, clé = `symbol`) transporte les bougies `1m` en direct et le rattrapage historique.
- `news` (`1` partition, clé = `query_group`) transporte les agrégats d'actualité GDELT 15 minutes.
- `annonces` (`1` partition, clé = `event_type`) reçoit les publications FRED et FOMC.

**Transfert et précision d'architecture :**
Le consommateur Spark Streaming `consumer_price.py` lit en continu le topic `price` par micro-lots de `10 secondes` avec checkpointing et écrit dans MongoDB, avant archivage vers HDFS Parquet. Par souci de transparence, les flux `news` et `annonces` persistent aussi directement en MongoDB via leurs producteurs : des consommateurs Spark additionnels dédiés restent facilement branchables sur ces topics.

---

# 09_3_1_unification_references

**À dire à l'oral (très important pour la méthodologie du professeur) :**
L'exemple classique du cours illustre parfaitement le problème avec **Dell XPS 9000** et **Dell XPS 2000** : des sources différentes écrivent un même produit de multiples façons (`"DELL XPS-9000"`, `"Dell XPS 9000 i7"`) qu'il faut unifier, tout en interdisant de fusionner par erreur deux références distinctes (`9000` vs `2000`) et en supprimant les faux produits ou accessoires hors catalogue.

**Application directe dans CryptoPulse :**
- Sur Binance, les identifiants sont techniques (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`). Dans la presse GDELT, on trouve `Bitcoin`, `spot-bitcoin`, `econ_bitcoin`, `Ethereum`, `Ether` ou `Solana`.
- Grâce aux expressions régulières strictes dans `src/common/shared.py` (`COIN_PATTERNS`), nous unifions chaque variante vers ses `3` références canoniques distinctes.
- Surtout, nous éliminons explicitement les faux positifs : un *negative lookahead* `(?!\s+beach)` rejette automatiquement la ville californienne **"Solana Beach"**, et les bornes `\bether\b` empêchent de compter par erreur les mots anglais `"together"` ou `"whether"`.

---

# 10_3_2_integration_agregation

**À dire à l'oral :**
Sous **Apache Spark**, nos jobs intègrent les cours HDFS Silver avec les `533` annonces US, les `18` séries FRED décalées et les agrégats de presse quotidiens sur la clé `(symbol, timestamp UTC)`.
Les `13,07 millions` de bougies `1m` sont ré-agrégées en `217 984` barres horaires et `9 095` barres journalières avec calcul des moyennes mobiles (`30 j`, `50 j`, `200 j`) et des z-scores d'activité.

**Enrichissement IA sur GPU (RTX 3070) :**
1. **FinBERT (`ProsusAI/finbert`) :** au lieu du ton générique GDELT, chaque titre financier des `157 416` articles est classé en Positif (`34 122`), Neutre (`81 692`) ou Négatif (`41 602`).
2. **Chronos-2 LoRA :** un modèle unique prédit conjointement BTC, ETH et SOL sur `50` fenêtres indépendantes de `14 jours` (`700` jours non vus), séparées de l'entraînement par un embargo strict de `14 jours` après décembre 2024.

---

# 11_3_3_stockage_mongodb

**À dire à l'oral :**
Côté stockage, nous avons séparé l'historique analytique massif et le service temps réel :
- **HDFS** stocke les couches Bronze/Silver/Gold en format Parquet compressé, dont `3 395` blocs vérifiés `HEALTHY` totalisant `906,6 Mo`.
- **MongoDB (`cryptopulse`)** regroupe `16` collections et `13 664 702` documents protégés par des index uniques. Les résultats analytiques finaux (régimes, probabilités contextuelles, études Q1–Q3 et prévisions `forecasts`) sont pré-agrégés afin que le dashboard réponde en moins de `20 millisecondes`.

---

# 12_4_orchestration_airflow

**À dire à l'oral (expliquer le DAG et la transparence) :**
Conformément à l'architecture cible du cours, notre DAG **Apache Airflow** (`cryptopulse_medallion_pipeline`) suit exactement l'ordre :
`Collecte → Ingestion → Spark → MongoDB (agrégation) → Visualisation`.
Sur le schéma du haut : la collecte lance le rattrapage, synchronise FRED et GDELT en parallèle, calcule FinBERT et `Q1 1s`, passe par Kafka et les `4` jobs Spark Silver/Gold, puis met à jour les agrégats IA dans MongoDB avant le dashboard Streamlit.

**Point d'honnêteté à mentionner au jury :**
Le DAG Airflow et son conteneur Docker dédié (port `8080`, profil `airflow`) sont bien implémentés et fonctionnels. Au quotidien sous Windows, pour ne pas consommer la mémoire d'un ordonnanceur permanent, notre lanceur 1-clic `start.ps1` couplé à `smart_sync.py` rejoue automatiquement la même séquence avant d'ouvrir l'interface.

---

# 13_5_1_resultats_macro_sync

**À dire à l'oral (comment lire les deux graphiques) :**
Voici nos premiers résultats empiriques sur l'impact des annonces macroéconomiques américaines :
- **À gauche (`Q1`, `245` annonces US à la seconde) :** la courbe mesure la corrélation des rendements autour de l'annonce. Le pic net se situe exactement à **`0 seconde`** (`r = 0,638` pour BTC–ETH et `r = 0,557` pour BTC–SOL). Même à l'échelle d'une seconde, les algorithmes arbitrent les trois cryptos simultanément.
- **Au centre (`Q3`) :** dès la minute `0` d'une publication **CPI**, **FOMC** ou **NFP**, le volume d'échange médian sur Bitcoin bondit de **`4 à 8 fois`** la normale par rapport aux jours ordinaires.
- **À droite (`Q2`) :** la courbe rouge (volatilité des prix) pique à `t = 0 min`, alors que la courbe bleue (volume d'articles GDELT) ne culmine qu'entre **`+45 et +60 minutes`** (ce qui inclut `~15 min` de délai d'indexation GDELT). Les prix précèdent donc la presse.

---

# 14_5_2_resultats_ia_finbert

**À dire à l'oral (comment expliquer la performance IA sans survendre) :**
Ces deux graphiques montrent l'évaluation réelle de **Chronos-2 LoRA** sur `700` jours totalement inconnus (`2025–2026`, avec embargo `14 j` et zéro fuite FRED) :
- **À gauche :** le prix réel vert reste à **`76,0 %`** à l'intérieur du couloir de probabilité à `80 %` prévu par l'IA (`78,7 %` sur ETH, `75,6 %` sur SOL). L'incertitude estimée est donc fiable.
- **Au centre :** pour anticiper les semaines de fortes turbulences (barres bleues), le modèle détecte **`13 semaines agitées sur 14`** sur Bitcoin (`AUC = 0,72`) contre seulement **`2/14`** pour la règle naïve qui suppose l'état du jour inchangé (`9/15` sur ETH, `11/13` sur SOL).
- **À droite :** les `157 416` titres notés par **FinBERT GPU** enrichissent directement ces prévisions.
- **Conclusion honnête sur les limites :** sur l'horizon `14` jours, la direction exacte hausse/baisse reste proche du pile ou face (`58 %` ± `14 pts` sur BTC) et l'erreur moyenne en dollars (`MAE`) ne bat pas le simple maintien du prix. L'IA apporte une vraie valeur sur la **gestion du risque et les fourchettes**, pas sur la prédiction magique du cours.

---

# 15_5_3_interface_conclusion

**À dire à l'oral (conclusion) :**
Pour rendre tous ces résultats accessibles sans jargon technique, l'application **Streamlit** (`localhost:8501`) est organisée en trois onglets clairs : *Market Today* pour le contexte immédiat et ses précautions (*pas un conseil financier*), *History & AI Forecast* affichant toujours le modèle face à la référence naïve, et *Economy & News Impact* pour suivre les annonces US et FinBERT en direct.

**En conclusion, nous avons répondu aux trois volets de la problématique :**
1. Une chaîne Big Data résiliente de `13,66 M` de documents combinant Kafka, Spark, HDFS, MongoDB et Airflow.
2. L'élimination méthodique des biais : unification stricte (adaptée de *Dell XPS*), décalage causal des données macro, embargo `14 jours` et granularité `1 seconde`.
3. Une interprétation transparente : l'IA anticipe solidement la volatilité et les zones probables sans prétendre prédire l'imprévisible. Je vous remercie pour votre attention et je suis prêt pour vos questions.
