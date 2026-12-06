# 3. Architecture Lambda et couche Gold

Les chiffres de cette section sont sourcés dans `docs/m2_metrics_source.md` ; les sorties brutes sont dans `docs/verification_logs/`.

## 3.1 Vue d'ensemble

CryptoSentinel surveille sept actifs (BTC, ETH, SOL, XRP, DOGE, SHIB, PEPE) et doit répondre à deux besoins qui s'opposent : un historique recalculé proprement (analyses, entraînement des modèles) et une réaction rapide au marché courant (alertes). L'architecture Lambda y répond avec trois couches qui partagent le même stockage Delta Lake sur MinIO, organisé en médaillon (Bronze brut, Silver nettoyé, Gold analytique). Le Bronze et le Silver sont produits par M1 ; M2 construit le Gold, les modèles et la couche de service.

```mermaid
flowchart LR
    B[Binance WebSocket + historique] --> K[(Kafka<br/>binance.trades.raw<br/>binance.orderbook.raw)]
    B --> H[Silver historique<br/>klines 1 min, ~3 mois]
    K --> S[Silver trades / carnet]
    H --> BATCH[Batch Layer<br/>batch_gold_job.py]
    S --> BATCH
    K --> SPEED[Speed Layer<br/>speed_streaming_job.py<br/>foreachBatch, trigger 10 s]
    FE{{features_engine.py<br/>trades_to_bars_1m + compute_features}} -.-> BATCH
    FE -.-> SPEED
    BATCH --> GW[(gold_market_windows)]
    SPEED --> GS[(gold_speed_windows<br/>gold_realtime_alerts)]
    GW --> REC[reconcile_gold_view.py<br/>watermark]
    GS --> REC
    REC --> GU[(gold_market_unified)]
    GU --> CUBE[build_gold_cube.py<br/>étoile OLAP]
    CUBE --> PG[(Postgres analytics.*)]
    SPEED --> PGS[(Postgres serving.*)]
    ML[MLflow Registry<br/>modèles Production] --> SPEED
    ML --> CUBE
    PG --> BI[Superset / Grafana - M3]
    PGS --> BI
```

| Couche | Rôle | Job M2 | Sortie |
|---|---|---|---|
| Batch | recalcul fiable de tout l'historique | `src/lambda/batch_gold_job.py` | `gold_market_windows` (une ligne par symbole et minute) |
| Speed | fraîcheur : trades Kafka vers features, score, alerte | `src/lambda/speed_streaming_job.py` | `gold_speed_windows`, `gold_realtime_alerts`, `serving.*` |
| Serving | vue unique pour les consommateurs | `src/lambda/reconcile_gold_view.py` | `gold_market_unified` |

## 3.2 Pourquoi Lambda plutôt que Kappa

Une architecture Kappa traite tout par un seul flux rejouable. Nous avons gardé Lambda pour trois raisons liées au projet, pas par principe.

1. **L'historique ne vient pas de Kafka.** Les trois mois de bougies d'une minute viennent d'un export de l'historique Binance chargé en batch ; Kafka ne contient que le flux récent. Rejouer le passé dans un flux supposerait de le réinjecter dans Kafka, avec un coût et un risque d'incohérence sans bénéfice.
2. **Deux besoins de latence différents.** L'entraînement et le cube OLAP veulent une table complète et stable ; l'alerte veut la dernière minute. Un batch recalculé de façon idempotente (MERGE sur `symbol, window_start`) couvre le premier, un micro-batch de 10 s le second.
3. **Charge disponible.** La machine de développement est limitée à 8 Go de RAM pour Docker. Le Speed Layer ne garde qu'un tampon de trades de trois heures, ce qui est compatible avec cette contrainte ; un Kappa conserverait et retraiterait tout le flux.

Le coût de Lambda est connu : deux chemins de calcul risquent de diverger. La section suivante explique comment nous l'avons supprimé.

## 3.3 Une seule définition des features : pas de duplication de logique

Le défaut classique d'une architecture Lambda est d'écrire la logique deux fois (une en batch, une en streaming) et de voir les résultats diverger. Ici, les deux couches importent le même module `src/common/features_engine.py` :

- `trades_to_bars_1m` agrège des trades (ou des bougies) en barres d'une minute ;
- `compute_features` calcule les 11 features sur ces barres (rendements, z-score du volume, pression acheteuse, volatilité réalisée, etc.).

Le Speed Layer n'utilise pas de fenêtres de Structured Streaming : Structured Streaming n'accepte pas les fonctions de fenêtrage non temporelles (`lag`, `rangeBetween` sur des lignes, `stddev` glissant) nécessaires à nos features. Nous utilisons donc `foreachBatch`, qui livre chaque micro-batch comme un DataFrame ordinaire. À chaque micro-batch, le job :

1. ajoute les nouveaux trades à un tampon Delta (conservé 3 h) ;
2. repère les minutes touchées et les recalcule en entier depuis le tampon, pour qu'une barre partielle soit toujours complétée ;
3. applique `compute_features` sur ces barres avec l'historique nécessaire (fenêtres basées sur le temps, `rangeBetween` en secondes, donc insensibles aux minutes manquantes) ;
4. charge les modèles Production du Registry MLflow (12,3 s au démarrage), calcule `pump_score` et `predicted_vol_5m` ;
5. fusionne (MERGE) les fenêtres et les alertes dans Delta, puis copie les dernières fenêtres dans Postgres (`serving.latest_windows`, `serving.realtime_alerts`).

La déduplication à l'entrée utilise un watermark de 30 secondes et `dropDuplicates` sur `(symbol, trade_id, trade_time)`, parce qu'un même trade peut être livré plus d'une fois (reprise après erreur, relecture du warm-up).

Règle d'alerte (identique pour toutes les barres) : une fenêtre est signalée si `pump_score ≥ 0,5` ou si la règle `z-volume > 3 et pression acheteuse > 0,7` est vraie. Elle est Rouge si `pump_score ≥ 0,7`, ou si la règle est vraie avec un rendement sur 5 minutes supérieur à 3 %, et Orange sinon.

## 3.4 Réconciliation batch / speed

Les deux couches écrivent des fenêtres pour les mêmes minutes. La vue `gold_market_unified` applique une règle simple : le batch fait foi avant le watermark, le speed après.

```
unifié = batch(window_start < watermark)  ∪  speed(window_start ≥ watermark)
```

Le watermark est le `max(window_start)` traité par le dernier run batch, enregistré dans la table `_batch_watermark` ; il avance donc avec le batch et ne dépend pas d'une heure fixe. En cas de recouvrement, le batch est prioritaire (`row_number` sur `(symbol, window_start)`), car il est recalculé sur le jeu de données complet.

Au 2026-12-06, le watermark est 2026-12-03 14:58:00 ; la vue contient 928 581 lignes issues du batch et 1 904 du speed. Le watermark n'avance que si le batch reçoit de nouvelles données Silver.

![Preuve de réconciliation](../screenshots/05_reconciliation_verify.png)
*Figure 3.1 : sortie du script de vérification `scripts/verify_lambda_reconciliation.py` (capture du 2026-12-06).*

## 3.5 Preuves

| Propriété | Preuve | Résultat |
|---|---|---|
| Aucun doublon dans le Gold | `scripts/check_gold_counts.py` : doublons sur la clé de chaque table | 0 doublon sur les 6 tables Gold |
| Idempotence du batch | batch lancé deux fois, comptes comparés | `gold_market_windows` : 928 588 lignes avant, après le 1er et après le 2e lancement |
| Continuité à la jonction | aucun symbole avec un trou supérieur à 31 minutes entre la dernière minute batch et la première minute speed | 0 symbole en échec |
| Même logique des deux couches | écart relatif maximal entre une feature calculée en batch et la même en speed, sur les fenêtres calculées par les deux | 1,588e-14 sur 10 fenêtres |

Limite à garder en tête : la comparaison de features ne porte que sur 10 fenêtres communes, car le Speed Layer ne tourne que depuis peu de temps. La preuve est cohérente (l'écart est de l'ordre de l'arrondi des flottants) mais statistiquement faible ; elle gagnera à être rejouée après quelques jours de Speed Layer.

## 3.6 Latence mesurée

Un pump simulé est injecté dans Kafka (`scripts/demo_pump_dump.py`, au prix réel du marché) et le script mesure le délai jusqu'à la création de l'alerte Rouge dans `serving.realtime_alerts`. Quatre mesures : 33, 31, 46 et 63 s. La cible de 30 s n'est donc pas atteinte, et le résultat varie d'un essai à l'autre.

Ce que nous savons : le trigger vaut 10 s, et sur un rejeu de 150 s les micro-batchs ont duré entre 13,6 et 23,7 s pour quelques centaines à quelques milliers de trades (le premier, de 40 000 trades, 48,5 s). Le temps de calcul d'un micro-batch dépasse donc l'intervalle de déclenchement. Ce que nous ne savons pas : la raison précise de l'écart entre 31 et 63 s ; l'hypothèse d'une machine chargée n'a pas été isolée. Une réorganisation du job a été essayée puis écartée faute de preuve (`docs/patches/speed_reorder_unverified.patch`).

![Spark UI pendant le Speed Layer](../screenshots/03_spark_ui_speed_layer.png)
*Figure 3.2 : le job de streaming dans l'interface Spark.*

![Alerte Rouge](../screenshots/04_alerte_rouge_pump_dump.png)
*Figure 3.3 : alerte Rouge créée par le pump simulé.*
