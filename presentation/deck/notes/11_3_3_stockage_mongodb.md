**À dire à l'oral :**
Côté stockage, nous avons séparé l'historique analytique massif et le service temps réel :
- **HDFS** stocke les couches Bronze/Silver/Gold en format Parquet compressé, dont `3 395` blocs vérifiés `HEALTHY` totalisant `906,6 Mo`.
- **MongoDB (`cryptopulse`)** regroupe `16` collections et `13 664 702` documents protégés par des index uniques. Les résultats analytiques finaux (régimes, probabilités contextuelles, études Q1–Q3 et prévisions `forecasts`) sont pré-agrégés afin que le dashboard réponde en moins de `20 millisecondes`.