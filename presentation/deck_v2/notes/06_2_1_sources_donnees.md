Nous combinons quatre méthodes de collecte complémentaires :
- Des **API** : WebSocket et REST Binance pour les bougies 1m et 1 seconde, l'API FRED pour `18` indicateurs économiques et leurs dates réelles de parution, et l'API GDELT toutes les 15 minutes.
- Du **Web Scraping** avec BeautifulSoup4 sur le site officiel de la Réserve fédérale (`federalreserve.gov`) pour récupérer les heures exactes des réunions FOMC (`14h` heure de New York).
- Des **fichiers CSV** officiels `data.binance.vision` pour reconstruire 9 ans d'historique sans perte, et les fichiers tabulés TSV de GDELT.
- Des sauvegardes brutes locales en zone Bronze et un calendrier consolidé de `533` chocs US.