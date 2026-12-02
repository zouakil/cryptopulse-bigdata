# Humanize PPT → PPT Master Source Contract

- Title: CryptoPulse : Architecture Big Data & Risque Crypto
- Language: en
- Original source: `C:\Users\zakar\OneDrive\Desktop\CryptoPulse\presentation\source_fr.md`
- Planned slides: 8

## Story authority

Humanize owns the audience-state-transfer story. Preserve this page order, page count,
message, and speaker intent unless the user explicitly changes them at PPT Master's
mandatory confirmation gate. PPT Master owns visual design, layout, SVG authoring,
native PowerPoint objects, transitions, and export.

## Media mapping

- `gpt-photo` maps to a PPT Master `Acquire Via: ai` image row unless the asset already exists.
- `screenshot` maps to a user/web factual image; never synthesize a fake UI.
- `svg-html` and `html-table` remain deterministic SVG/native table work, not generated pictures.
- Remotion/HyperFrames slots are intent records. PPT Master may represent them with native
  PowerPoint motion, a static keyframe, or a narrated/video-export route; it must report the
  chosen fallback because PPT Master does not embed arbitrary Humanize MP4 slots by default.

## Per-slide contract

### S01 · CryptoPulse : Architecture Big Data & Risque Crypto

- Role: `hook`
- Message: CryptoPulse — Plateforme Big Data & IA d'A
- Speaker intent: 抓住注意力：先把观众从信息疲劳里拉出来。
- Layout hint (non-binding): `S01-cover-hero`
- Visible content:
  - CryptoPulse — Plateforme Big Data & IA d'A
  - nalyse des Marchés Crypto
- Media:
  - image: kind=`gpt-photo`; asset_path=`assets/s01-image.png`; purpose=Set emotional anchor for the opening page
    - prompt_hint: Slide title: CryptoPulse : Architecture Big Data & Risque Crypto | Slide message: CryptoPulse — Plateforme Big Data & IA d'A | Page role: Open the deck. Set emotional anchor. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).

### S02 · CONTEXTE GÉNÉRAL DU PROJET

- Role: `context`
- Message: CONTEXTE GÉNÉRAL DU PROJET
- Speaker intent: 建立共同背景：说明为什么现在要听这件事。
- Layout hint (non-binding): `S04-context-system`
- Visible content:
  - CONTEXTE GÉNÉRAL DU PROJET
- Media:
  - diagram: kind=`svg-html`; asset_path=`assets/s02-diagram.svg`; purpose=Show the system relationship or scope
    - prompt_hint: Slide title: CONTEXTE GÉNÉRAL DU PROJET | Slide message: CONTEXTE GÉNÉRAL DU PROJET | Page role: Establish common ground. Show system / scope. | Asset guidance: Diagram: render as inline SVG or HTML table, deterministic, no text overflow.

### S03 · 1.1 Problématique

- Role: `tension`
- Message: Contexte : Marché des crypto-actifs (BTCUS
- Speaker intent: 制造认知张力：指出旧理解和真实问题之间的差距。
- Layout hint (non-binding): `S06-tension-comparison`
- Visible content:
  - Contexte : Marché des crypto-actifs (BTCUS
  - DT, ETHUSDT, SOLUSDT) coté en continu 24h/24 et 7j/7, extrêmement volatil et exposé simultanément aux annonces
- Media:
  - image: kind=`svg-html`; asset_path=`assets/s03-image.svg`; purpose=Show before/after or contradiction visually
    - prompt_hint: Slide title: 1.1 Problématique | Slide message: Contexte : Marché des crypto-actifs (BTCUS | Page role: Highlight the gap or contradiction. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).

### S04 · 1.2 Solution proposée

- Role: `method`
- Message: Solution envisagée : Architecture Big Data
- Speaker intent: 给出方法：把复杂信息变成可执行路径。
- Layout hint (non-binding): `S07-process-21x9`
- Visible content:
  - Solution envisagée : Architecture Big Data
  - Lambda / Médaillon (Bronze → Silver → Gold) baptisée CryptoPulse, combinant ingestion événementielle, traiteme
- Media:
  - diagram: kind=`svg-html`; asset_path=`assets/s04-diagram.svg`; purpose=Diagram the process / decision tree / flow
    - prompt_hint: Slide title: 1.2 Solution proposée | Slide message: Solution envisagée : Architecture Big Data | Page role: Walk through the process / decision tree. | Asset guidance: Diagram: render as inline SVG or HTML table, deterministic, no text overflow.
  - video: kind=`remotion-clip`; asset_path=`assets/s04-video.mp4`; purpose=8-12s process clip that walks through the method
    - prompt_hint: Slide title: 1.2 Solution proposée | Slide message: Solution envisagée : Architecture Big Data | Page role: Walk through the process / decision tree. | Asset guidance: Short loop clip (8-12s), deterministic motion, no narration.

### S05 · 1.3 Architecture de la solution

- Role: `proof`
- Message: Architecture globale en 5 couches reliées 
- Speaker intent: 给出证据：用案例、步骤或指标证明它不是口号。
- Layout hint (non-binding): `S12-proof-metrics`
- Visible content:
  - Architecture globale en 5 couches reliées 
  - de bout en bout : Sources de données : API REST/WebSocket Binance, archives CSV/ZIP Binance, FRED API, scrapin
- Media:
  - image: kind=`screenshot`; asset_path=`assets/s05-image.png`; purpose=Screenshot evidence of the real UI or result
    - prompt_hint: Slide title: 1.3 Architecture de la solution | Slide message: Architecture globale en 5 couches reliées  | Page role: Show evidence: real UI, screenshots, before/after. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).
  - diagram: kind=`svg-html`; asset_path=`assets/s05-diagram.svg`; purpose=Diagram the comparison or supporting structure
    - prompt_hint: Slide title: 1.3 Architecture de la solution | Slide message: Architecture globale en 5 couches reliées  | Page role: Show evidence: real UI, screenshots, before/after. | Asset guidance: Diagram: render as inline SVG or HTML table, deterministic, no text overflow.
  - video: kind=`remotion-clip`; asset_path=`assets/s05-video.mp4`; purpose=Short before/after or result clip
    - prompt_hint: Slide title: 1.3 Architecture de la solution | Slide message: Architecture globale en 5 couches reliées  | Page role: Show evidence: real UI, screenshots, before/after. | Asset guidance: Short loop clip (8-12s), deterministic motion, no narration.

### S06 · COLLECTE DES DONNÉES

- Role: `takeaway`
- Message: COLLECTE DES DONNÉES
- Speaker intent: 收束行动：让观众带走一句可复述的方法。
- Layout hint (non-binding): `S22-takeaway`
- Visible content:
  - COLLECTE DES DONNÉES
- Media:
  - image: kind=`svg-html`; asset_path=`assets/s06-image.svg`; purpose=Visual summary that reinforces the closing judgment
    - prompt_hint: Slide title: COLLECTE DES DONNÉES | Slide message: COLLECTE DES DONNÉES | Page role: Close the deck. Reinforce the judgment. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).

### S07 · 2.1 Sources de données

- Role: `takeaway`
- Message: API : Binance Spot WebSocket & REST API : 
- Speaker intent: 收束行动：让观众带走一句可复述的方法。
- Layout hint (non-binding): `S22-takeaway`
- Visible content:
  - API : Binance Spot WebSocket & REST API : 
  - clôtures 1m en direct (wss://stream.binance.com) et klines REST /api/v3/klines en résolutions 1m et 1s. FRED A
- Media:
  - image: kind=`svg-html`; asset_path=`assets/s07-image.svg`; purpose=Visual summary that reinforces the closing judgment
    - prompt_hint: Slide title: 2.1 Sources de données | Slide message: API : Binance Spot WebSocket & REST API :  | Page role: Close the deck. Reinforce the judgment. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).

### S08 · 2.2 Préparation des données

- Role: `takeaway`
- Message: Nettoyage : Filtrage des lignes GDELT malf
- Speaker intent: 收束行动：让观众带走一句可复述的方法。
- Layout hint (non-binding): `S22-takeaway`
- Visible content:
  - Nettoyage : Filtrage des lignes GDELT malf
  - ormées (< 16 colonnes), suppression du bruit <PAGELINKS et extraction propre de <PAGETITLE, échappement HTML/U
- Media:
  - image: kind=`svg-html`; asset_path=`assets/s08-image.svg`; purpose=Visual summary that reinforces the closing judgment
    - prompt_hint: Slide title: 2.2 Préparation des données | Slide message: Nettoyage : Filtrage des lignes GDELT malf | Page role: Close the deck. Reinforce the judgment. | Asset guidance: Image: must be visually anchored, no Chinese text in the image (Chinese labels go in the slide layout).
