# Section README : Lambda + ML (Membre 2)
*À coller dans le README racine (absent du dépôt à ce jour, pour éviter un conflit de fusion).*

## Architecture
Bronze → Silver (M1) → **Batch** (`gold_market_windows`, MERGE idempotent, watermark) et **Speed** (Kafka → `foreachBatch` → mêmes `compute_features` + modèles MLflow Production) → **vue unifiée** `gold_market_unified` → étoile Gold → Postgres → Superset.

## Résultats ML (MLflow http://localhost:5001, test chronologique après le 2026-10-13, embargo 15 min)
| Modèle | Choisi | Résultat (test) | Référence |
|---|---|---|---|
| `cryptosentinel_pump_dump` v1 | Random Forest | PR-AUC globale 0,568 ; réelle 0,271 ; synthétique 0,605 ; rappel réel 0,78 à seuil 0,7, précision 0,21 (33 alertes) | règle de base z>3 & achats>0,7 : précision 0, rappel 0, 2 369 alertes (rejeu du 2026-12-06) |
| `cryptosentinel_volatility` v1 | Random Forest | RMSE 0,000600, MAE 0,000348, R² 0,523 | naïf (vol 15 min) RMSE 0,000637 ; régression linéaire RMSE 0,000606 (run `facd364a`) |

## Captures d'écran (dans l'ordre de la démo)
Toutes issues de la stack réelle (session du 2026-12-06), sans donnée factice ni identifiant visible. Les sorties texte brutes sont dans `docs/screenshots/*.txt`.

### 01 : comparaison des modèles (MLflow)
![Comparaison GBT vs Random Forest](screenshots/01_mlflow_comparaison_runs.png)
*Page « Comparing 2 Runs » de MLflow : le Random Forest bat le GBT sur la PR-AUC de test (0,568 contre 0,493) et le F1 (0,538 contre 0,500) ; en bas, le RMSE de la volatilité (0,00060) et le R² (0,523) du run retenu.*
**Prouve** : le choix du modèle est fondé sur des métriques chronologiques tracées, et le champion n'est pas le plus coûteux (27 s d'entraînement contre 71 s). Les lignes de métriques ont été filtrées dans la page pour la lisibilité (valeurs inchangées) ; la comparaison native de MLflow plante sur l'expérience de volatilité, d'où la page de run.

### 02 : Model Registry
![Registre des modèles](screenshots/02_mlflow_registry_production.png)
*Les deux modèles `cryptosentinel_pump_dump` et `cryptosentinel_volatility` en version 1, stage `Production` (affichage « stages » de MLflow ; l'alias `champion` est posé en parallèle).*
**Prouve** : la promotion est gouvernée (Registry, pas de fichier copié à la main), et le speed layer charge exactement ces versions.

### 03 : cluster Spark pendant le Speed Layer
![Spark UI](screenshots/03_spark_ui_speed_layer.png)
*Spark Master : 1 worker (2 cœurs, 2 Go), application `CryptoSentinel-Speed-Layer` en cours d'exécution et exécutions précédentes terminées.*
**Prouve** : le flux temps réel tourne sur le cluster (streaming `foreachBatch`) avec le budget mémoire annoncé.

### 04 : alerte Rouge sur un pump simulé (temps réel)
![Alerte Rouge](screenshots/04_alerte_rouge_pump_dump.png)
*Injection de `demo_pump_dump.py` sur PEPEUSDT à 16:09:16 UTC ; alerte `Rouge` (pump_score 0,99, z-volume 10, achats 89 %) créée en base à 16:09:47, soit 31 s (deux autres mesures : 33 s et 46 s, voir `docs/m2_verification.md`).*
**Prouve** : la chaîne Kafka → features → modèle → Postgres fonctionne de bout en bout. Le délai est calculé à la main (heure d'injection contre `created_at`) ; il est proche de la cible de 30 s sans l'atteindre, et varie de 31 à 63 s selon la charge.

### 05 : réconciliation Lambda
![Vérification de la réconciliation](screenshots/05_reconciliation_verify.png)
*`verify_lambda_reconciliation.py` : 0 doublon sur (symbol, window_start), jonction batch → speed d'une minute pour les 7 actifs, écart relatif maximal des features batch/speed de 1,6e-14.*
**Prouve** : l'anti-duplication (un seul `compute_features` pour les deux couches) et la réconciliation par watermark. La comparaison ne porte que sur 10 fenêtres communes (au-delà des 36 min d'échauffement du speed) : c'est une preuve par échantillon, pas un recalcul exhaustif.

### 06 : requête OLAP CUBE
![CUBE](screenshots/06_cube_olap_q1.png)
*Q1 sur l'étoile Gold : total général (928 637 fenêtres, 11 649 alertes) puis sous-totaux par catégorie, session et jour (extrait des 24 premières lignes).*
**Prouve** : le cube analytique est interrogeable en CUBE/ROLLUP/GROUPING SETS et les sous-totaux sont cohérents (3 108 + 2 941 + 5 600 alertes = 11 649).

### 07 (bonus) : Delta Lake sur MinIO
![MinIO](screenshots/07_minio_gold_delta.png)
*Bucket `lakehouse/gold` : tables batch, speed, vue unifiée, étoile (dimensions et faits) et jeu d'entraînement ML.*
**Prouve** : l'architecture Médaillon sur stockage objet (Delta sur MinIO).

## Limites à assumer (honnêteté devant le jury)
- Seulement ~4 épisodes de pump réels sur la période : les labels sont calibrés (+1,5 %, z>3, drawdown < -1 %, 15 min) et complétés par des épisodes **synthétiques** ; la PR-AUC réelle (0,27) est bien plus faible que la synthétique (0,61). Le détecteur est un prototype, précision réelle ~0,2.
- Les scores du cube sur l'historique d'avant le 2026-10-13 sont **dans l'échantillon** : seule la colonne `scored_out_of_sample` est citable.
- Détection à la minute : un pump suivi d'un dump dans la même minute se compense dans la bougie (invisible). Latence mesurée de 31 à 63 s selon les essais (cible 30 s non atteinte), dominée par le trigger de 10 s et des micro-batchs de 8 à 48 s sur 2 cœurs.
- Le warm-up du speed est limité par la rétention Kafka ; la réconciliation suppose un batch récent.
- Données de marché 24/7 : la « session » est UTC, pas des heures de bourse.

## Notes pour le rapport et les slides 7-9
- **Lambda vs Kappa** : Kappa (tout en streaming) aurait évité le double code, mais le recalcul historique (klines Binance sur 4 mois) et l'entraînement sont naturellement batch. On garde Lambda et on neutralise son défaut (deux codes) par un module unique `features_engine`.
- **Anti-duplication** : même fonction pour batch et speed ; MERGE idempotent ; clé `(symbol, window_start)`.
- **Réconciliation** : coupure au watermark du dernier batch (pas un « T-1h » fixe), priorité au batch ; preuve : 0 doublon, jonction de 1 min sur 7 actifs, écart de features 1,6e-14.
- **Features** : 11, calculées sur fenêtres temporelles en secondes (robustes aux trous), z-score borné, VWAP, sessions UTC.
- **ML** : labels futurs uniquement pour la cible, split chronologique + embargo, validation croisée chronologique, PR-AUC comme métrique (classes déséquilibrées), promotion au Registry seulement si meilleur.
- Slide 7 = architecture Lambda ; slide 8 = features + ML (tableau ci-dessus) ; slide 9 = démo alerte + limites.
