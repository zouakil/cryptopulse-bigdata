**À dire à l'oral (très important pour la méthodologie du professeur) :**
L'exemple classique du cours illustre parfaitement le problème avec **Dell XPS 9000** et **Dell XPS 2000** : des sources différentes écrivent un même produit de multiples façons (`"DELL XPS-9000"`, `"Dell XPS 9000 i7"`) qu'il faut unifier, tout en interdisant de fusionner par erreur deux références distinctes (`9000` vs `2000`) et en supprimant les faux produits ou accessoires hors catalogue.

**Application directe dans CryptoPulse :**
- Sur Binance, les identifiants sont techniques (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`). Dans la presse GDELT, on trouve `Bitcoin`, `spot-bitcoin`, `econ_bitcoin`, `Ethereum`, `Ether` ou `Solana`.
- Grâce aux expressions régulières strictes dans `src/common/shared.py` (`COIN_PATTERNS`), nous unifions chaque variante vers ses `3` références canoniques distinctes.
- Surtout, nous éliminons explicitement les faux positifs : un *negative lookahead* `(?!\s+beach)` rejette automatiquement la ville californienne **"Solana Beach"**, et les bornes `\bether\b` empêchent de compter par erreur les mots anglais `"together"` ou `"whether"`.