**À dire à l'oral :**
Sous **Apache Spark**, nos jobs intègrent les cours HDFS Silver avec les `533` annonces US, les `18` séries FRED décalées et les agrégats de presse quotidiens sur la clé `(symbol, timestamp UTC)`.
Les `13,07 millions` de bougies `1m` sont ré-agrégées en `217 984` barres horaires et `9 095` barres journalières avec calcul des moyennes mobiles (`30 j`, `50 j`, `200 j`) et des z-scores d'activité.

**Enrichissement IA sur GPU (RTX 3070) :**
1. **FinBERT (`ProsusAI/finbert`) :** au lieu du ton générique GDELT, chaque titre financier des `157 416` articles est classé en Positif (`34 122`), Neutre (`81 692`) ou Négatif (`41 602`).
2. **Chronos-2 LoRA :** un modèle unique prédit conjointement BTC, ETH et SOL sur `50` fenêtres indépendantes de `14 jours` (`700` jours non vus), séparées de l'entraînement par un embargo strict de `14 jours` après décembre 2024.