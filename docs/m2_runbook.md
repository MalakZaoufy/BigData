# Runbook Membre 2 : Analytics, Lambda, ML

Tout s'exécute **dans les conteneurs**. Raccourci utilisé ci-dessous :

```bash
SUB='docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2'
```
(zsh : définir une fonction `sub() { docker exec ... "$@"; }` plutôt qu'une variable.) Durées mesurées sur Mac 8 GB / 4 CPU alloués à Docker, données : ~930 k fenêtres d'1 minute, 7 actifs.

## 0. Préparation (une fois)
| Commande | Rôle |
|---|---|
| `docker compose --profile core up -d` puis `--profile mlops` | stack ; MLflow sur http://localhost:5001 |
| `bash scripts/init_analytics_db.sh` | crée `analytics_db` + schémas `serving`, `analytics` |
| `bash scripts/setup_ml_deps.sh` | matplotlib/pytest hors image (dans `data/_pylib*`) |
| `bash scripts/run_tests.sh` | 14 tests (features, labels) |

Rafraîchir les entrées : `bronze_stream_writer.py`, `bronze_to_silver.py` (M1, mode availableNow).

## 1. Pipeline
| # | Script (`/opt/spark-apps/...`) | Entrée → Sortie | Durée | RAM |
|---|---|---|---|---|
| 1 | `src/lambda/batch_gold_job.py` | Silver klines+trades → `gold/gold_market_windows`, `gold/_batch_watermark` | 57 s | exec 1 Go |
| 2 | `src/ml/prepare_training_data.py` | gold_market_windows → `gold/ml_training_set` | ~3 min | 1 Go |
| 3 | `src/ml/train_pump_dump.py` (`docker exec -e GIT_COMMIT=$(git rev-parse --short HEAD) ...`) | ml_training_set → MLflow `cryptosentinel-pump-dump` | 124 s | 1 Go |
| 4 | `src/ml/train_volatility.py` | idem → `cryptosentinel-volatility` | 184 s | 1 Go |
| 5 | `src/ml/promote_models.py` (`docker exec cs-spark-master python3 ...`) | Registry → Production + alias `champion` si meilleur | 5 s | – |
| 6 | `src/lambda/speed_streaming_job.py [--warmup-minutes 60 --trigger-seconds 10 --run-seconds N --no-jdbc]` | Kafka `binance.trades.raw`, `binance.orderbook.raw` → `gold_speed_bars/windows`, `gold_realtime_alerts`, Postgres `serving.*` | continu ; micro-batch 8-12 s lors des premiers essais, 13,6-23,7 s au rejeu du 2026-12-06 | driver 768 Mo + exec 1 Go |
| 7 | `src/lambda/reconcile_gold_view.py` | batch + speed → `gold/gold_market_unified` | 27 s | 1 Go |
| 8 | `scripts/verify_lambda_reconciliation.py` | contrôle (code retour 0/1) | 30 s | 1 Go |
| 9 | `src/analytics/build_gold_cube.py` | unified + modèles Production → 3 dimensions + `gold_fact_market_windows` | 35 s | 1 Go |
| 10 | `src/analytics/run_olap_queries.py` | `sql/analytics_cube_queries.sql` (6 requêtes CUBE/ROLLUP/GROUPING SETS) | ~20 s | 1 Go |
| 11 | `src/analytics/sync_gold_to_postgres.py` | étoile → `analytics_db.analytics.*` (+ index) | 22 s | 1 Go |

Ordre pour le DAG (M3) : 1 → 7 → 9 → 11, le job 6 étant un service continu ; 2-5 sont hebdomadaires/manuels.

## 2. Démo Pump & Dump (soutenance)
```bash
docker cp scripts/simulate_pump_dump.py cs-binance-ingestor:/tmp/ ; docker cp scripts/demo_pump_dump.py cs-binance-ingestor:/tmp/
docker exec cs-binance-ingestor python /tmp/demo_pump_dump.py --symbol PEPEUSDT --duration 100   # pump soutenu 50 s
docker exec cs-postgres psql -U cryptosentinel -d analytics_db -c "select * from serving.realtime_alerts order by created_at desc limit 3"
```
Mesuré : alerte `Rouge` (score 0,71, règle z-volume 4,5 et achats 89 %) **31 à 63 s** après le début du pump selon les essais (33 s, 31 s, 46 s, 63 s ; source : `docs/m2_verification.md`), avec le job speed en régime stable.
Pourquoi `demo_pump_dump.py` : le simulateur de M1 a un prix de base figé (PEPE = 0,000021 vs 0,0000034 réel) et enchaîne pump + dump dans la même minute ; les bougies se referment au prix de départ, donc rien à détecter. `duration 16` ne déclenche pas d'alerte : c'est attendu et à expliquer.

## 2 bis. Surveillance
```bash
docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/observability/monitor_pipeline.py   # ~25 s ; ne pas lancer pendant un autre job Spark
```
Détail, seuils et résultats : `docs/m2_surveillance.md`.

## 3. Pièges rencontrés
- **MLflow en cluster** : `mlflow.spark.log_model(..., dfs_tmpdir="s3a://lakehouse/tmp/mlflow_log")` et `spark.hadoop.fs.defaultFS=s3a://lakehouse` sont obligatoires, sinon seuls des fichiers `_SUCCESS` sont stockés (données dans le /tmp du worker) et le chargement échoue avec « RDD is empty ». `promote_models.py` refuse un modèle sans données.
- **Chargement des modèles** : `src/ml/registry_loader.py` copie l'artefact sur MinIO puis `PipelineModel.load` (chemin versionné par run).
- zsh : entourer `local[1]` de guillemets ; pas de `timeout` sur macOS.
- Disque : surveiller `df -h /` ; ne jamais `docker system prune -a` ni `down -v`.

## 4. Choix à défendre
- **Postgres JDBC plutôt que Spark Thrift Server** pour Superset : pas de service JVM de plus (~1 Go) sur 16 Go, connecteur natif, requêtes BI rapides ; contrepartie : copie à rafraîchir.
- **foreachBatch** : les fonctions de fenêtre ne sont pas supportées en streaming ; on réagrège les minutes touchées depuis un buffer de trades puis on appelle le même `compute_features` que le batch (preuve : écart batch/speed 1,6e-14).
- **Vue unifiée matérialisée** (table Delta) plutôt que vue SQL : pas de metastore Hive dans la stack.
