**À dire à l'oral :**
Pour résoudre ces trois verrous, CryptoPulse met en œuvre une architecture **Lambda / Médaillon** complète :
- Au démarrage (`start.ps1` et `smart_sync.py`), le système détecte les périodes hors ligne et comble automatiquement tous les trous avant d'ouvrir l'interface.
- Chaque donnée est unifiée en UTC, les séries FRED sont décalées de leur délai réel de publication (`+1 j` à `+60 j`), et nous n'utilisons qu'un seul modèle prédictif unifié (**Chronos-2 LoRA**) enrichi par le sentiment local **FinBERT**.
- Côté provenance : les cours viennent de **Binance** (`2017-08` à `2026-12`), la macroéconomie vient de la **FRED API** et du site officiel de la **Fed**, et l'actualité vient de **GDELT 2.0 GKG**.