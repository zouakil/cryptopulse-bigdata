**À dire à l'oral :**
Avant toute analyse, la donnée brute passe par quatre étapes de préparation :
1. **Nettoyage :** rejet des lignes GDELT malformées (`< 16` colonnes), suppression des URL bruitées `<PAGE_LINKS>` et extraction propre des titres `<PAGE_TITLE>`.
2. **Dédoublonnage :** garanti à la fois par `dropDuplicates` sous Spark et par des index composites uniques côté MongoDB (`uniq_symbol_open_time`, `uniq_news_url`).
3. **Données manquantes :** `catch_up.py` repère automatiquement les trous horaires ou journaliers pour rejouer les bougies manquantes, tandis que les séries macro utilisent un remplissage strictement causal.
4. **Normalisation :** tout est converti en UTC, et chaque série FRED est décalée de son vrai délai légal de publication (`+45 j` pour le CPI, `+60 j` pour le PCE/M2).

**Schéma cible :**
Comme demandé, le schéma conserve explicitement `product_id` (mappé au symbole unifié `"BTCUSDT"`), `price` (prix de clôture numérique `59493.98`) et `date_price` (horodatage UTC ISO `"2026-12-02T20:21:00Z"`), enrichis ensuite par le volume et les scores NLP/régime.