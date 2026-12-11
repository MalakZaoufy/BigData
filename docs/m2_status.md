# Membre 2 : état et reprise (à lire après un /clear)

Branche : `feat/m2-analytics-ml` (39 commits locaux, **non poussés** : 403 sur le dépôt de Malak). Détail : `docs/m2_runbook.md` (commandes et durées), `docs/data_contracts.md` §5 (colonnes Gold), `docs/m2_ml_lambda_readme.md` (captures, limites, notes rapport), `docs/m2_progress.md` (journal, quiz, phrases d'oral).

## 1. Ce qui est fait (7 étapes)
| # | Étape | Script | Table / sortie Gold |
|---|---|---|---|
| 1 | Environnement + rejeu Bronze → Silver | `src/lakehouse/*` (M1), `scripts/run_tests.sh` | Silver klines + trades |
| 2 | Moteur de features partagé (11 features) | `src/common/features_engine.py` | (module, 14 tests) |
| 3 | Batch Layer | `src/lambda/batch_gold_job.py` | `gold_market_windows`, `_batch_watermark` |
| 4 | ML (labels, entraînement, Registry) | `src/ml/prepare_training_data.py`, `train_pump_dump.py`, `train_volatility.py`, `promote_models.py` | `ml_training_set`, modèles MLflow Production |
| 5 | Speed Layer | `src/lambda/speed_streaming_job.py` | `gold_speed_bars`, `gold_speed_windows`, `gold_realtime_alerts` + Postgres `serving.*` |
| 6 | Réconciliation | `src/lambda/reconcile_gold_view.py`, `scripts/verify_lambda_reconciliation.py` | `gold_market_unified` |
| 7 | Cube analytique | `src/analytics/build_gold_cube.py`, `run_olap_queries.py`, `sync_gold_to_postgres.py`, `sql/analytics_cube_queries.sql` | `gold_dim_asset`, `gold_dim_time`, `gold_dim_risk_level`, `gold_fact_market_windows` + Postgres `analytics.*` |

Captures de la démo : `docs/screenshots/01…07_*.png` (+ `.txt` bruts).

## 2. Résultats chiffrés (test chronologique après le 2026-10-13)
| Mesure | Valeur |
|---|---|
| Anti-pump, Random Forest (retenu) | PR-AUC 0,568 ; F1 0,538 (tout), 0,229 (réel) ; PR-AUC réelle 0,271, synthétique 0,605 |
| Anti-pump, GBT | PR-AUC 0,493 ; F1 0,500 |
| Règle de base z>3 & achats>0,7 | précision 0, rappel 0 (2 369 alertes sur le test réel du rejeu du 2026-12-06 ; source : `docs/verification_logs/train_pump_dump.txt`) |
| Volatilité, Random Forest (retenu) | RMSE 0,000600 ; MAE 0,000348 ; R² 0,523 (naïf : RMSE 0,000637 ; son R², non conservé par MLflow, est à confirmer ; rejeu du 2026-12-06 : naïf R² 0,456) |
| Latence de l'alerte Rouge | **31 à 63 s** (4 mesures : 33 s et 31 s à la main sur `created_at`, 46 s par `scripts/verify_m2_chain.sh`) ; cible 30 s non atteinte |
| Doublons dans `gold_market_unified` | **0** |
| Jonction batch → speed | 1 min sur les 7 actifs |
| Écart de features batch/speed | 1,6e-14 (10 fenêtres communes) |
| Cube | 928 637 faits, 11 649 alertes (3 108 + 2 941 + 5 600 par catégorie) |
| Durées | batch 57 s, réconciliation 27 s, cube 35 s, sync Postgres 22 s, entraînements 124 s et 184 s |

## 3. Commandes de démo, dans l'ordre
```bash
cd "/Users/zakiii/Big Data /BigData"            # espace final dans « Big Data » : garder les guillemets
df -h /                                          # >= 8 Go libres, sinon docker builder prune -f

# 1) Services (SANS Airflow, Kafka Connect ni Kafka UI : RAM)
open -a Docker                                   # si Docker Desktop est éteint
docker compose up -d minio minio-init postgres kafka spark-master spark-worker binance-ingestor mlflow
docker compose ps                                # tout « Up » ; MLflow : http://localhost:5001, Spark UI : :8081, MinIO : :9001
bash scripts/init_analytics_db.sh                # une seule fois (idempotent)

# 2) Job speed (un seul job Spark à la fois : le master est limité à 1,5 Go)
docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
  /opt/spark-apps/src/lambda/speed_streaming_job.py \
  --warmup-minutes 60 --checkpoint-suffix _demo$(date +%s) --run-seconds 600
# --checkpoint-suffix neuf : évite de rejouer un vieux retard Kafka. --warmup-minutes 60 : le modèle a besoin de ~45 min d'historique.

# 3) Attendre ~2 min jusqu'à des micro-batchs « [SPEED] batch N : <8000 trades » (régime stable).
#    Les alertes créées pendant ce rattrapage viennent du REJEU de Kafka : ne pas les confondre avec la démo.

# 4) Pump (dans un second terminal)
docker cp scripts/simulate_pump_dump.py cs-binance-ingestor:/tmp/
docker cp scripts/demo_pump_dump.py     cs-binance-ingestor:/tmp/
date -u +%H:%M:%S                                # noter l'heure d'injection
docker exec cs-binance-ingestor python /tmp/demo_pump_dump.py --symbol PEPEUSDT --duration 100

# 5) Vérification (alerte attendue ~30 s après)
docker exec cs-postgres psql -U cryptosentinel -d analytics_db -c \
 "select symbol, risk_level, round(pump_score::numeric,2), reason, to_char(created_at,'HH24:MI:SS') from serving.realtime_alerts order by created_at desc limit 3"

# 6) Après la fin du job speed : réconciliation, cube, OLAP, sync (un job à la fois)
SUB="docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2"
$SUB /opt/spark-apps/src/lambda/reconcile_gold_view.py          # (zsh : utiliser une fonction sub() { ... "$@"; })
$SUB /opt/spark-apps/scripts/verify_lambda_reconciliation.py    # attendu : « TOUS LES CONTRÔLES PASSENT »
$SUB /opt/spark-apps/src/analytics/build_gold_cube.py
$SUB /opt/spark-apps/src/analytics/run_olap_queries.py
$SUB /opt/spark-apps/src/analytics/sync_gold_to_postgres.py
```
Ne pas utiliser `simulate_pump_dump.py` seul : prix de base figé et pump+dump dans la même minute, aucune alerte (voir runbook §2).

## 4. Limites connues
- **Latence 31 à 63 s** pour une cible de 30 s : trigger de 10 s + micro-batch de 8-12 s (premiers essais) à 22-48 s (vérification du 2026-12-06) sur 2 cœurs ; cause du ralentissement non établie (voir `docs/m2_verification.md` §4).
- **RAM du master : 1,5 Go** (limite du conteneur dans `docker-compose.yml`, fichier de M1). Avec un retard Kafka ou deux jobs Spark en parallèle, l'exécuteur est perdu (« Executor heartbeat timed out », `MetadataFetchFailedException`). Un seul job Spark à la fois ; Airflow, Kafka Connect, Kafka UI éteints pendant les mesures.
- **Patch non appliqué et non vérifié** : `docs/patches/speed_reorder_unverified.patch` (écrit l'alerte dans Postgres avant le MERGE des fenêtres, trigger 5 s). Quatre tentatives de mesure ont été invalidées (rattrapage Kafka, machine chargée, warm-up de 10 min, exécuteur perdu) ; aucun gain n'est prouvé. À réessayer après avoir augmenté la mémoire du master, avec l'accord de M1. Application : `git apply docs/patches/speed_reorder_unverified.patch`.
- **Précision réelle ≈ 0,2** : 4 épisodes réels seulement, complétés par des épisodes synthétiques. Scores d'avant le 2026-10-13 dans l'échantillon (utiliser `scored_out_of_sample`).
- **Détection à la minute** : un pump+dump dans la même minute s'annule dans la bougie.
- **Réconciliation** : vérifiée sur 10 fenêtres communes ; le watermark de `gold_market_unified` date du 2026-12-03 tant que `batch_gold_job` n'est pas relancé.
- **MLflow** : port hôte **5001** ; 2 runs `FAILED` historiques (anciens échecs « Wrong FS ») ; la comparaison native plante sur l'expérience de volatilité.
- **Push GitHub** bloqué (403) : voir tâche 3.

## 5. Reste à faire
- Pousser la branche (droits d'écriture ou fork + PR), envoyer `docs/pr_m1_infra.md` à M1.
- **M3 : DAG Airflow** (un job Spark à la fois), ordre : `batch_gold_job` → `reconcile_gold_view` → `verify_lambda_reconciliation` → `build_gold_cube` → `sync_gold_to_postgres` ; `speed_streaming_job` en service continu (pas dans le DAG). Même préfixe pour tous : `docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/<chemin>` avec `src/lambda/batch_gold_job.py`, `src/lambda/reconcile_gold_view.py`, `scripts/verify_lambda_reconciliation.py` (code retour 0/1), `src/analytics/build_gold_cube.py`, `src/analytics/sync_gold_to_postgres.py`. Réentraînement (hebdomadaire/manuel) : `src/ml/prepare_training_data.py`, `train_pump_dump.py`, `train_volatility.py`, puis `docker exec cs-spark-master python3 /opt/spark-apps/src/ml/promote_models.py`.
- **M3 : Superset / Grafana** sur Postgres `analytics_db` (hôte `postgres`, port 5432, identifiants du `.env`, jamais en clair dans Git) :
  - schéma `analytics` (étoile, rafraîchi par `sync_gold_to_postgres.py`) : `gold_fact_market_windows`, `gold_dim_asset`, `gold_dim_time`, `gold_dim_risk_level` ;
  - schéma `serving` (temps réel, rafraîchi toutes les ~10 s par le job speed) : `latest_windows` (dernières 120 min : close, volume, vwap, return_1m/5m, volume_zscore_30m, buy_pressure_ratio, realized_vol_15m, avg_spread_bps, avg_orderbook_imbalance, pump_score, predicted_vol_5m, category, market_session) et `realtime_alerts` (24 h : alert_id, symbol, window_start, pump_score, predicted_vol_5m, risk_level Vert/Orange/Rouge, reason, created_at, updated_at).
- Rapport et slides 7-9 (notes dans `docs/m2_ml_lambda_readme.md`), répétition de la démo avec l'ordre ci-dessus.

## Tâche 3 – qualité du code (terminée)
- Nouveau `src/common/config.py` : chemins S3A, URI MLflow, bootstrap Kafka, JDBC Postgres lus dans l'environnement avec valeurs par défaut (aucun secret).
- `--help` fonctionne pour les 12 scripts Spark/Python de M2, `demo_pump_dump.py` et `verify_m2_chain.sh`. Nouveaux arguments : `reconcile_gold_view.py`, `promote_models.py`, `run_olap_queries.py`, `sync_gold_to_postgres.py`, `verify_lambda_reconciliation.py`, `build_gold_cube.py --oos-from` (par défaut : début réel du split test, au lieu d'une date en dur).
- Docstrings françaises sur toutes les fonctions et modules ; imports et constantes inutilisés supprimés ; aucun print de debug ni TODO.
- Non-régression : tests 14/14 et chaîne complète `verify_m2_chain.sh` rejouée sur le code refactorisé, 17 étapes OK ; comptes Delta et Postgres identiques après rejeu (idempotence). Latence de cette exécution : **63 s** (voir ci-dessus : 31 à 63 s, cible 30 s non atteinte).

## Tâche 4 – livraison Git (en attente de décision)
- `gh` : compte ZAKii4 ; `MalakZaoufy/BigData` : `push: false` pour ce compte, d'où le 403 (pas un problème de token).
- Branche `feat/m2-analytics-ml` : 31 commits d'avance sur `origin/malakzaoufy`, 36 sur `origin/main`. Fichiers M1 touchés : `docker-compose.yml`, `docker/*`, `services/binance_ingestor/ingestor.py`.
- Description de PR : `docs/pr_m2_analytics_ml.md`. Option A (collaborateur) ou B (fork + PR) : choix de l'utilisateur, aucun push effectué.

## Tâche 5 – intégration M3 (document écrit)
- `docs/m2_integration_m3.md` : 6 tâches Airflow avec commandes et durées mesurées, exemple de DAG (dans le doc uniquement), SQL de 6 graphiques Superset et 4 panneaux Grafana (testés sur Postgres), liste de lineage.
- `docs/data_contracts.md` : la section 5 Gold existe depuis le commit `34335bf` ; elle ne décrit pas encore `serving.latest_windows`, `serving.realtime_alerts`, la copie `analytics.*` ni `gold_speed_orderbook_1m` : à ajouter après accord de l'utilisateur (fichier partagé). Aucune émission OpenLineage dans les jobs.

## Qualité (règles ajoutées) et tâche 6
- Correctifs : synchro Postgres (`reWriteBatchedInserts`, connexions fermées, DDL idempotents, `cache`/`unpersist` ; 38,9/39,1 s -> 22,8/23,1 s), cube en un seul passage, bug `import os` de `registry_loader.py` trouvé par ruff.
- `scripts/run_lint.sh` (ruff, sans erreur), 20 tests, `scripts/capture_verification_logs.sh` -> `docs/verification_logs/` (40 exécutions, toutes rc=0 ; deux lancements pour batch, cube, synchro, promotion : comptes identiques).
- `docs/m2_metrics_source.md` : chaque chiffre avec sa source ; `scripts/check_doc_consistency.py` vérifie fichiers, tables et colonnes cités (0 erreur).
- Tâche 6 : `docs/rapport/section3_architecture_lambda.md`, `section4_analytics_ml.md`, `section7_limites_perspectives.md`.
- Constat à retenir pour la soutenance : test réel = 9 positifs seulement ; 84,1 % des positifs d'entraînement sont synthétiques ; latence 31 à 63 s.

## Surveillance (ajoutée)
- `src/observability/` + `docs/m2_surveillance.md` : 26 contrôles par relevé dans `serving.monitoring_metrics` (vue `serving.monitoring_latest`). Premier relevé : 17 OK, 2 WARN, 7 CRIT (batch en retard de 80 h ; dérive forte des features, cause non établie).
- Défaut corrigé grâce à la surveillance : `serving.latest_windows` vidée par un arrêt du job ; rafraîchissement désormais atomique (`jdbc_utils.execute_transaction`).
- 30 tests, lint propre. Reste : câblage Grafana/Airflow par M3 ; surveillance sans Spark pour tourner en continu.
