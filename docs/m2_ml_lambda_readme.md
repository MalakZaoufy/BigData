# Section README : Lambda + ML (Membre 2)
*À coller dans le README racine (absent du dépôt à ce jour, pour éviter un conflit de fusion).*

## Architecture
Bronze → Silver (M1) → **Batch** (`gold_market_windows`, MERGE idempotent, watermark) et **Speed** (Kafka → `foreachBatch` → mêmes `compute_features` + modèles MLflow Production) → **vue unifiée** `gold_market_unified` → étoile Gold → Postgres → Superset.

## Résultats ML (MLflow http://localhost:5001, test chronologique après le 2026-10-13, embargo 15 min)
| Modèle | Choisi | Résultat (test) | Référence |
|---|---|---|---|
| `cryptosentinel_pump_dump` v1 | Random Forest | PR-AUC globale 0,568 ; réelle 0,271 ; synthétique 0,605 ; rappel réel 0,78 à seuil 0,7, précision 0,21 (33 alertes) | règle de base z>3 & achats>0,7 : précision 0, rappel 0, 2 362 alertes |
| `cryptosentinel_volatility` v1 | Random Forest | RMSE 0,000600, MAE 0,000348, R² 0,523 | naïf (vol 15 min) RMSE 0,000637, R² 0,464 ; régression linéaire 0,000606 |

## Captures d'écran à faire
1. MLflow : liste des runs de `cryptosentinel-pump-dump` (colonne `pr_auc`) et page du modèle enregistré en Production.
2. MLflow : matrice de confusion + importances d'un run.
3. Spark UI (http://localhost:8081) pendant le job speed.
4. Postgres/Superset : table `serving.realtime_alerts` avec l'alerte `Rouge` PEPEUSDT.
5. Sortie de `verify_lambda_reconciliation.py` (« TOUS LES CONTRÔLES PASSENT »).
6. Résultat de la requête Q1 (CUBE) dans Superset.

## Limites à assumer (honnêteté devant le jury)
- Seulement ~4 épisodes de pump réels sur la période : les labels sont calibrés (+1,5 %, z>3, drawdown < -1 %, 15 min) et complétés par des épisodes **synthétiques** ; la PR-AUC réelle (0,27) est bien plus faible que la synthétique (0,61). Le détecteur est un prototype, précision réelle ~0,2.
- Les scores du cube sur l'historique d'avant le 2026-10-13 sont **dans l'échantillon** : seule la colonne `scored_out_of_sample` est citable.
- Détection à la minute : un pump suivi d'un dump dans la même minute se compense dans la bougie (invisible). Latence mesurée ~31 s (cible 30 s), dominée par le trigger de 10 s et un micro-batch de 8-12 s sur 2 cœurs.
- Le warm-up du speed est limité par la rétention Kafka ; la réconciliation suppose un batch récent.
- Données de marché 24/7 : la « session » est UTC, pas des heures de bourse.

## Notes pour le rapport et les slides 7-9
- **Lambda vs Kappa** : Kappa (tout en streaming) aurait évité le double code, mais le recalcul historique (klines Binance sur 4 mois) et l'entraînement sont naturellement batch. On garde Lambda et on neutralise son défaut (deux codes) par un module unique `features_engine`.
- **Anti-duplication** : même fonction pour batch et speed ; MERGE idempotent ; clé `(symbol, window_start)`.
- **Réconciliation** : coupure au watermark du dernier batch (pas un « T-1h » fixe), priorité au batch ; preuve : 0 doublon, jonction de 1 min sur 7 actifs, écart de features 1,6e-14.
- **Features** : 11, calculées sur fenêtres temporelles en secondes (robustes aux trous), z-score borné, VWAP, sessions UTC.
- **ML** : labels futurs uniquement pour la cible, split chronologique + embargo, validation croisée chronologique, PR-AUC comme métrique (classes déséquilibrées), promotion au Registry seulement si meilleur.
- Slide 7 = architecture Lambda ; slide 8 = features + ML (tableau ci-dessus) ; slide 9 = démo alerte + limites.
