# 01_couverture

Bonjour à tous. Je vous présente **CryptoPulse**, un projet Big Data qui cherche à comprendre concrètement comment les annonces économiques américaines et l'actualité financière mondiale font bouger Bitcoin, Ethereum et Solana.
Pour y répondre sans biais, nous croisons `245` grands chocs économiques analysés à la seconde, `157 416` titres de presse notés par intelligence artificielle (FinBERT) et `700` jours d'évaluation de risque avec Chronos-2, sur une base de `13,66 millions` de documents.

---

# 02_sommaire

Voici notre fil conducteur en cinq étapes : nous partons d'abord des questions posées sur le marché crypto, les annonces US et la presse (Contexte), puis nous voyons comment les données sont collectées sous Kafka, unifiées et analysées sous Spark et MongoDB, orchestrées par Airflow, et enfin quelles réponses chiffrées ressortent de nos graphiques.

---

# 03_1_1_problematique

Le point de départ du projet part d'une question très concrète sur les crypto-monnaies : Bitcoin, Ethereum et Solana cotent 24h/24 et subissent des mouvements brutaux lors des annonces américaines (inflation CPI, taux de la Fed FOMC, emploi NFP) et des vagues d'articles de presse.
Nous devions donc résoudre trois enjeux imbriqués :
1. D'abord, répondre à **trois questions précises** : quelle est l'ampleur réelle d'un choc économique (`Q3`) ? Laquelle de BTC, ETH ou SOL réagit avant les autres (`Q1`, invisible avec des bougies d'une minute) ? Et la presse devance-t-elle le prix ou ne fait-elle que suivre après coup (`Q2`) ?
2. Ensuite, éviter les **pièges entre presse et économie** : un titre sur la ville *"Solana Beach"* ne doit pas compter pour Solana, le ton générique ne suffit pas à comprendre un titre financier, et les chiffres d'inflation sortent avec retard (mal alignés, ils font voir le futur à l'IA).
3. Enfin, relever le **défi Big Data et utilisateur** : relier `13 M+` de bougies sans trou malgré les arrêts, vérifier honnêtement si l'IA aide vraiment, et tout restituer sans jargon.

---

# 04_1_2_solution_proposee

Pour répondre directement à ces trois défis, **CryptoPulse** combine une architecture Médaillon et trois choix ciblés :
- Pour trancher `Q1`, `Q2` et `Q3`, la plateforme croise les données à la **seconde** autour des annonces, à la **minute** pour mesurer l'explosion des échanges, et par tranches de **15 minutes** face au flux mondial d'articles GDELT.
- Pour nettoyer les actualités et l'économie, nous appliquons des filtres stricts contre les faux noms, nous faisons relire les `157 416` titres par **FinBERT** sur GPU, et nous décalons chaque série économique **FRED** à sa date légale de sortie.
- Enfin, côté prévision, un modèle unique (**Chronos-2**) est testé face à une règle simple après synchronisation automatique au démarrage. Le tableau de droite montre exactement à quelle question sert chaque source : Binance (`Q1`/`Q3`), FRED & FOMC (`t = 0`), GDELT & FinBERT (`Q2` et signal de presse).

---

# 05_1_3_architecture_schema

Voici la circulation complète des données de gauche à droite en cinq couches :
1. Les sources externes : cours Binance temps réel et archives, API FRED avec scraping du calendrier Fed, et flux presse GDELT toutes les 15 minutes.
2. Les collecteurs et le rattrapage poussent les messages dans trois topics Apache Kafka (`price`, `news`, `annonces`).
3. Spark Streaming traite le direct toutes les 10 secondes pendant que les jobs batch préparent les couches agrégées et que la carte graphique exécute FinBERT et Chronos-2.
4. Les historiques immuables sont conservés en Parquet sous HDFS (`906 Mo`), tandis que les résultats prêts à lire vont dans MongoDB (`16` collections), orchestrés par un DAG Airflow.
5. Enfin, l'application Streamlit présente l'ensemble en trois vues simples.

---

# 06_2_1_sources_donnees

Nous combinons quatre méthodes de collecte complémentaires :
- Des **API** : WebSocket et REST Binance pour les bougies 1m et 1 seconde, l'API FRED pour `18` indicateurs économiques et leurs dates réelles de parution, et l'API GDELT toutes les 15 minutes.
- Du **Web Scraping** avec BeautifulSoup4 sur le site officiel de la Réserve fédérale (`federalreserve.gov`) pour récupérer les heures exactes des réunions FOMC (`14h` heure de New York).
- Des **fichiers CSV** officiels `data.binance.vision` pour reconstruire 9 ans d'historique sans perte, et les fichiers tabulés TSV de GDELT.
- Des sauvegardes brutes locales en zone Bronze et un calendrier consolidé de `533` chocs US.

---

# 07_2_2_preparation_schema

Avant l'analyse, quatre étapes garantissent la propreté des données : rejet des lignes malformées et des URL parasites, dédoublonnage strict sous Spark et par index uniques MongoDB, comblement des trous horaires après interruption via archives CSV, et conversion unifiée en heure UTC avec décalage causal des indicateurs économiques.
Comme l'illustre le tableau de droite, chaque observation suit un schéma normalisé articulé autour de `product_id` (l'identifiant d'actif unifié comme `"BTCUSDT"`), `price` (le prix de clôture numérique) et `date_price` (l'horodatage UTC), complétés par le volume et le score de presse.

---

# 08_2_3_ingestion_kafka

Apache Kafka joue le rôle de tampon de sécurité avec garantie de livraison (`acks=all`) : il sépare la collecte rapide du traitement.
Les flux sont répartis dans trois topics : `price` (`3` partitions indexées par actif) pour les bougies, `news` (`1` partition) pour les articles de presse et `annonces` (`1` partition) pour le calendrier macroéconomique.
Spark Streaming consomme en continu le topic `price` toutes les 10 secondes avec reprise sur incident vers MongoDB et archivage HDFS Parquet. À noter que `news` et `annonces` enregistrent également directement leurs lots vers MongoDB côté producteurs tout en restant ouverts à d'autres consommateurs Spark.

---

# 09_3_1_unification_references

Quand on croise plusieurs sources, le même actif apparaît sous des noms différents : par exemple sur un jeu de données multi-sources, il faut regrouper `"DELL XPS-9000"` et `"Dell XPS 9000 i7"` sous `"Dell XPS 9000"`, mais ne surtout pas les mélanger avec `"Dell XPS 2000"`, tout en éliminant les accessoires ou références invalides.
Dans CryptoPulse, nous appliquons exactement cette règle entre Binance et les titres GDELT : `"bitcoin"`, `"BTC"` ou `"spot-bitcoin"` sont unifiés vers `BTCUSDT` en gardant chaque crypto séparée, tandis que nos filtres excluent explicitement les faux positifs comme la ville californienne **"Solana Beach"** ou des mots anglais contenant `"ether"` comme `"together"` ou `"whether"`.

---

# 10_3_2_integration_agregation

Une fois les références propres, Spark joint sur la clé commune UTC les cours, les `533` chocs US, les `18` séries macro décalées et les agrégats de presse, puis compresse les `13` millions de minutes en `217 984` barres horaires et `9 095` barres journalières avec indicateurs de tendance et z-scores.
Côté intelligence artificielle sur RTX 3070, **FinBERT** classe chacun des `157 416` titres en positif, neutre ou négatif (signal qui compte pour ~25 % des variables explicatives), et le modèle unique **Chronos-2 LoRA** apprend conjointement sur BTC, ETH et SOL avec un embargo strict de 14 jours avant la période de test de `700` jours (`2025–2026`).

---

# 11_3_3_stockage_mongodb

Le stockage sépare clairement le calcul analytique massif du service interactif.
MongoDB centralise `16` collections et `13,66` millions de documents répartis entre séries de prix live/historiques, articles notés et données macro, ainsi que les résultats agrégés Gold pour afficher l'interface en moins de 20 millisecondes.
En parallèle, le lac HDFS conserve `3 395` fichiers Parquet sains (`906,6 Mo`) servant de base colonnaire compressée pour Spark et l'entraînement IA.

---

# 12_4_orchestration_airflow

Pour automatiser ce cycle de bout en bout, nous avons défini le DAG Apache Airflow `cryptopulse_medallion_pipeline` qui enchaîne toutes les 6 heures :
1. Collecte et rattrapage (prix puis FRED/GDELT en parallèle, suivis de FinBERT et de l'étude 1s).
2. Bus Kafka et ingestion streaming.
3. Jobs Spark Silver et Gold.
4. Mise à jour des agrégats et prévisions dans MongoDB.
5. Actualisation du dashboard Streamlit.
Le DAG tourne dans le conteneur Airflow (port 8080) et peut aussi être rejoué automatiquement à la demande au démarrage via `start.ps1`.

---

# 13_5_1_q3_impact_annonces

Passons aux réponses chiffrées aux questions posées au début. Première question (`Q3`) : **quel est l'impact réel des annonces économiques américaines sur le volume échangé ?**
Sur le graphique de gauche, dès la minute `t = 0` de la publication, la ligne de volume bondit verticalement par rapport aux jours normaux en pointillés gris, puis redescend progressivement en une quinzaine de minutes.
À droite, on voit le classement exact sur Bitcoin : l'inflation (`CPI`) multiplie les échanges par **15,4 fois** la médiane, les décisions de taux de la Fed (`FOMC`) par **11,7 fois** et l'emploi (`NFP`) par **11,7 fois**, contre seulement `×4,4` lors d'une journée normale. Ce choc se vérifie que le marché soit haussier, baissier ou calme.

---

# 14_5_2_q1_reaction_seconde

Deuxième question posée au départ (`Q1`) : **entre Bitcoin, Ethereum et Solana, quelle crypto réagit en premier ?**
Avec des bougies d'une minute, on voyait `0 minute` d'écart ; nous sommes donc descendus à la **seconde exacte** sur `245` grandes annonces US.
La courbe montre que la corrélation reste quasi nulle partout ailleurs et forme un pic unique exactement à **`lag = 0 seconde`** (`r = 0,64` entre BTC et ETH, `r = 0,56` entre BTC et SOL). Dès une seconde d'écart, la corrélation disparaît.
Conclusion nette : aucune crypto ne part avant les autres — les algorithmes d'arbitrage alignent les trois cours dans la même seconde.

---

# 15_5_3_q2_presse_vs_prix

Troisième question posée en 1.1 (`Q2`) : **la presse financière anticipe-t-elle le marché ou réagit-elle après le prix ?**
À gauche, autour des annonces américaines, la courbe **rouge** (volatilité du prix Bitcoin) pique instantanément à `t = 0`, alors que la courbe **bleue** (volume d'articles GDELT) ne décolle qu'après.
À droite, la corrélation croisée décalée montre toutes les barres dominantes du côté positif, avec un maximum net à **`+60 minutes`** (`r = 0,11`). Même en tenant compte d'environ `15 minutes` de délai technique d'indexation du flux GDELT, la réponse est claire : la presse commente le mouvement après coup, elle ne le devance pas.

---

# 16_5_4_ia_risque_finbert

Quatrième question : **que prédit vraiment notre modèle Chronos-2 enrichi par FinBERT sur `700` jours jamais vus ?**
À gauche, la courbe verte du prix réel Bitcoin reste à **`76,0 %`** à l'intérieur du couloir de probabilité à `80 %` prévu par l'IA (`78,7 %` sur ETH, `75,6 %` sur SOL) : la mesure d'incertitude est bien calibrée.
À droite, sur l'alerte précoce des semaines agitées, l'IA capture **`13` semaines sur `14`** sur Bitcoin (`AUC = 0,72`) contre seulement `2/14` si l'on se contente de reconduire le régime du jour.
En revanche — et c'est une limite assumée honnêtement — sur la simple direction hausse/baisse à 14 jours (`58 % ± 14 %`) ou l'erreur moyenne en dollars, le modèle ne bat pas une règle naïve : son utilité réelle est la gestion du **risque** et des fourchettes.

---

# 17_5_5_interface_conclusion

Pour finir, tous ces résultats s'affichent dans trois onglets Streamlit accessibles sans jargon technique : **Market Today**, **History & AI Forecast** et **Economy & News Impact**.
En refermant la boucle sur nos questions de départ : nous avons démontré que les annonces US déclenchent un choc immédiat (`×15,4` sur CPI), que BTC, ETH et SOL réagissent à la même seconde (`0 s`), que la presse commente le mouvement après coup (`+60 min`), et qu'un modèle sans fuite d'information permet d'anticiper `13/14` semaines agitées sur Bitcoin sans prétendre deviner la direction exacte. Merci de votre attention !
