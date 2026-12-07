# Intégration M2 → M3 (Airflow, Superset, Grafana, lineage)

Ce document dit à M3 quoi câbler. Aucun fichier de `dags/`, `dashboards/` ou `monitoring/` n'est modifié par M2 : les exemples de code ci-dessous sont à copier par M3.
Durées = mesurées le 2026-12-06 sur la chaîne complète `scripts/verify_m2_chain.sh` (Mac, Docker Desktop 8 Go / 4 CPU, `data/_verif2/steps.tsv`) ; elles incluent ~15-20 s de démarrage Spark par job.

## 1. Airflow

Prérequis : conteneurs `cs-spark-master`, `cs-spark-worker`, `cs-minio`, `cs-postgres`, `cs-mlflow` démarrés. Le conteneur `cs-airflow` monte `./src`, `./scripts`, `./dags` mais n'a pas de binaire Spark : les tâches exécutent donc `docker exec cs-spark-master …` (il faut que `cs-airflow` ait accès à `docker.sock`, ou un `SparkSubmitOperator` avec une connexion `spark://spark-master:7077` si M3 installe le provider). Les paramètres Spark communs sont :

```
SPARK="/opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2"
```
Un seul job Spark à la fois (RAM) : `pool=spark_pool` avec 1 slot.

| Ordre | task_id | Commande (dans `cs-spark-master`) | Dépend de | Durée observée | Si échec |
|---|---|---|---|---|---|
| 1 | `reconcile_lambda_gold` | `$SPARK /opt/spark-apps/src/lambda/batch_gold_job.py` puis `$SPARK /opt/spark-apps/src/lambda/reconcile_gold_view.py` | Silver à jour (M1) | batch 56 s + réconciliation 52 s | MERGE idempotent : relancer sans risque |
| 2 | `build_analytics_cube` | `$SPARK /opt/spark-apps/src/analytics/build_gold_cube.py` | 1 et ≥ 1 modèle Production | 74 s | Réécrit les tables d'étoile : relancer |
| 3 | `train_pump_dump_model` | `$SPARK /opt/spark-apps/src/ml/prepare_training_data.py` puis `/opt/spark-apps/src/ml/train_pump_dump.py` (`-e GIT_COMMIT=<sha>`) | 1 | préparation 49 s + entraînement 192 s | Aucun modèle promu, l'ancien reste en Production |
| 4 | `train_volatility_model` | `$SPARK /opt/spark-apps/src/ml/train_volatility.py` | 3 (jeu `ml_training_set`) | 279 s | idem |
| 5 | `evaluate_and_promote_mlflow` | `python3 /opt/spark-apps/src/ml/promote_models.py` | 3 et 4 | 2 s | Sans effet destructif : ne promeut que si strictement meilleur |
| 6 | `refresh_serving_tables` | `$SPARK /opt/spark-apps/src/analytics/sync_gold_to_postgres.py` | 2 (et 5 pour des scores à jour) | 41 s | Table par table (truncate + insert) : relancer en entier |

Chaîne : `reconcile_lambda_gold >> [train_pump_dump_model >> train_volatility_model >> evaluate_and_promote_mlflow] >> build_analytics_cube >> refresh_serving_tables`.
Le cube utilise les modèles Production : il passe donc après la promotion. Durée totale séquentielle : environ 13 min (somme des étapes ci-dessus).
Fréquences suggérées : réconciliation + cube + synchro chaque heure ou chaque nuit ; entraînement chaque semaine (déclenchement manuel au début).

Le Speed Layer n'est pas un DAG : c'est un service continu à lancer une fois :
`$SPARK /opt/spark-apps/src/lambda/speed_streaming_job.py --warmup-minutes 60` (il écrit `serving.latest_windows` et `serving.realtime_alerts`).
Il demande `POSTGRES_USER` / `POSTGRES_PASSWORD` dans l'environnement du conteneur Spark.

Exemple (à placer dans `dags/` par M3) :

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = ("docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 "
         "--driver-memory 768m --executor-memory 1g --total-executor-cores 2")
APPS = "/opt/spark-apps"

def spark_task(task_id, script, timeout_min=15):
    return BashOperator(task_id=task_id, bash_command="%s %s/%s" % (SPARK, APPS, script),
                        pool="spark_pool", execution_timeout=timedelta(minutes=timeout_min))

with DAG("m2_analytics_ml", start_date=datetime(2026, 12, 1), schedule="@daily", catchup=False,
         default_args={"retries": 1, "retry_delay": timedelta(minutes=2)}) as dag:
    batch = spark_task("batch_gold", "src/lambda/batch_gold_job.py")
    reconcile = spark_task("reconcile_lambda_gold", "src/lambda/reconcile_gold_view.py")
    prepare = spark_task("prepare_training_data", "src/ml/prepare_training_data.py")
    pump = spark_task("train_pump_dump_model", "src/ml/train_pump_dump.py")
    vol = spark_task("train_volatility_model", "src/ml/train_volatility.py", 20)
    promote = BashOperator(task_id="evaluate_and_promote_mlflow",
                           bash_command="docker exec cs-spark-master python3 %s/src/ml/promote_models.py" % APPS)
    cube = spark_task("build_analytics_cube", "src/analytics/build_gold_cube.py")
    sync = spark_task("refresh_serving_tables", "src/analytics/sync_gold_to_postgres.py")
    batch >> reconcile >> prepare >> pump >> vol >> promote >> cube >> sync
```
Créer le pool : `airflow pools set spark_pool 1 "jobs Spark M2"`.

## 2. Superset

Connexion : base `analytics_db` sur le conteneur `cs-postgres` (hôte `postgres`, port 5432), URI `postgresql+psycopg2://<user>:<mot_de_passe>@postgres:5432/analytics_db` (identifiants du `.env`, jamais dans le dépôt). Créer l'objet via `scripts/init_analytics_db.sh` si les schémas n'existent pas.

Tables du schéma `analytics` (étoile) :
- `gold_fact_market_windows` : `asset_key, time_key, risk_key, window_start, volume_usdt, vwap, close, return_5m, realized_vol, predicted_vol, pump_score, volume_zscore_30m, buy_pressure_ratio, is_alert, scored_out_of_sample, layer_source`
- `gold_dim_asset` : `asset_key, symbol, base_asset, category, tier`
- `gold_dim_time` : `time_key, full_date, hour, day_of_week, day_name, market_session`
- `gold_dim_risk_level` : `risk_key, risk_label` (1 Normal, 2 Volatilité élevée, 3 Suspicion Pump & Dump)

`realized_vol` et `predicted_vol` sont des écarts-types de rendements par minute (fractions) ; ×10 000 pour les afficher en points de base. `predicted_vol` n'est valable que pour `scored_out_of_sample = true` (période de test, hors entraînement).

Les 6 graphiques proposés (SQL validé sur la base réelle le 2026-12-06) :

1. **KPI** (Big Number) : alertes, fenêtres, % d'alertes, volatilité réalisée sur 7 jours.
```sql
SELECT count(*) FILTER (WHERE is_alert) AS alertes, count(*) AS fenetres,
       round(100.0*count(*) FILTER (WHERE is_alert)/count(*),3) AS pct_alertes,
       round((avg(realized_vol)*10000)::numeric,2) AS vol_realisee_bps
FROM analytics.gold_fact_market_windows
WHERE window_start >= (SELECT max(window_start) FROM analytics.gold_fact_market_windows) - interval '7 days';
```
2. **Heatmap session × catégorie** (% d'alertes) :
```sql
SELECT t.market_session, a.category, round((100.0*avg(f.is_alert::int))::numeric,3) AS pct_alertes
FROM analytics.gold_fact_market_windows f JOIN analytics.gold_dim_time t USING (time_key) JOIN analytics.gold_dim_asset a USING (asset_key)
GROUP BY 1,2 ORDER BY 1,2;
```
3. **Top actifs** (barres) :
```sql
SELECT a.symbol, a.category, count(*) FILTER (WHERE f.is_alert) AS alertes,
       round((100.0*avg(f.is_alert::int))::numeric,3) AS pct_alertes, round((sum(f.volume_usdt)/1e9)::numeric,2) AS volume_mds_usdt
FROM analytics.gold_fact_market_windows f JOIN analytics.gold_dim_asset a USING (asset_key)
GROUP BY 1,2 ORDER BY alertes DESC LIMIT 7;
```
4. **Volatilité prédite vs réalisée** (courbes, test hors échantillon) :
```sql
SELECT date_trunc('day', window_start) AS jour, avg(realized_vol)*10000 AS realisee_bps, avg(predicted_vol)*10000 AS predite_bps
FROM analytics.gold_fact_market_windows WHERE scored_out_of_sample GROUP BY 1 ORDER BY 1;
```
5. **Évolution des alertes** (barres par jour) :
```sql
SELECT date_trunc('day', f.window_start) AS jour, r.risk_label, count(*) AS fenetres
FROM analytics.gold_fact_market_windows f JOIN analytics.gold_dim_risk_level r USING (risk_key)
WHERE f.risk_key = 3 GROUP BY 1,2 ORDER BY 1;
```
6. **Journal des alertes** (table) :
```sql
SELECT created_at, symbol, risk_level, round(pump_score::numeric,2) AS pump_score, reason
FROM serving.realtime_alerts ORDER BY created_at DESC LIMIT 50;
```
Les graphiques 1 à 5 se rafraîchissent après `refresh_serving_tables` ; le 6 est temps réel (mis à jour toutes les ~10 s par le Speed Layer).

## 3. Grafana

Source de données PostgreSQL : hôte `postgres:5432`, base `analytics_db`, utilisateur en lecture seule recommandé. Tables (schéma `serving`, alimentées en continu) :
- `serving.latest_windows` : `symbol, window_start, close, volume, vwap, return_1m, return_5m, volume_zscore_30m, buy_pressure_ratio, realized_vol_15m, avg_spread_bps, avg_orderbook_imbalance, pump_score, predicted_vol_5m, category, market_session`
- `serving.realtime_alerts` : `alert_id, symbol, window_start, pump_score, predicted_vol_5m, risk_level, reason, created_at, updated_at`

Seuils (couleurs) sur `pump_score` : **Vert < 0,5 ; Orange 0,5 à 0,7 ; Rouge ≥ 0,7** (les mêmes que dans le job speed ; une alerte Orange ou Rouge peut aussi venir de la règle z-volume > 3 et achats > 70 %, voir la colonne `reason`).

Panneaux :
- **Alertes rouges 24 h** (Stat, seuils 0 vert / 1 orange / 5 rouge) :
  `SELECT count(*) AS alertes_rouges FROM serving.realtime_alerts WHERE risk_level = 'Rouge' AND created_at >= now() AT TIME ZONE 'UTC' - interval '24 hours';`
- **Pump score par actif** (Time series, format Time series) :
  `SELECT window_start AS "time", symbol, pump_score FROM serving.latest_windows WHERE $__timeFilter(window_start) ORDER BY 1;`
- **État courant par actif** (Table, colonne `niveau` colorée) :
  ```sql
  SELECT DISTINCT ON (symbol) symbol, window_start, close, round(pump_score::numeric,2) AS pump_score,
         CASE WHEN pump_score >= 0.7 THEN 'Rouge' WHEN pump_score >= 0.5 THEN 'Orange' ELSE 'Vert' END AS niveau
  FROM serving.latest_windows ORDER BY symbol, window_start DESC;
  ```
- **Journal d'alertes** (Table) : même requête que le graphique 6 de Superset, avec `LIMIT 20`.
- Intervalle de rafraîchissement : 10 s.
Remarque : `serving.latest_windows` ne garde que les 120 dernières minutes (table réécrite à chaque micro-batch) : ne pas s'en servir pour l'historique, utiliser `analytics.*`.

## 4. Lineage (Marquez / OpenLineage)

Les jobs M2 n'émettent pas encore d'événements OpenLineage (non fait, hors périmètre M2). Liste à déclarer côté M3 (namespace `cryptosentinel`, stockage `s3a://lakehouse`) :

| Job | Entrées | Sorties |
|---|---|---|
| `batch_gold_job` | `silver/historical_klines_1m`, `silver/trades` | `gold/gold_market_windows`, `gold/_batch_watermark` |
| `speed_streaming_job` | Kafka `binance.trades.raw`, `binance.orderbook.raw`, modèles MLflow Production | `gold/gold_speed_windows`, `gold/gold_speed_orderbook_1m`, `gold/gold_realtime_alerts`, `serving.latest_windows`, `serving.realtime_alerts` |
| `reconcile_gold_view` | `gold/gold_market_windows`, `gold/gold_speed_windows`, `gold/_batch_watermark` | `gold/gold_market_unified` |
| `prepare_training_data` | `gold/gold_market_windows` | `gold/ml_training_set` |
| `train_pump_dump` | `gold/ml_training_set` | modèle MLflow `cryptosentinel_pump_dump` |
| `train_volatility` | `gold/ml_training_set` | modèle MLflow `cryptosentinel_volatility` |
| `promote_models` | runs MLflow | Registry : stage Production + alias `champion` |
| `build_gold_cube` | `gold/gold_market_unified` (ou `--source`), `gold/ml_training_set`, modèles Production | `gold/gold_dim_asset`, `gold_dim_time`, `gold_dim_risk_level`, `gold_fact_market_windows` |
| `sync_gold_to_postgres` | tables d'étoile `gold/gold_*` | `analytics.gold_*` (Postgres) |

(Topics Kafka : `binance.trades.raw` et `binance.orderbook.raw`, contrat M1 dans `docs/data_contracts.md`.)

## 4 bis. Surveillance

`docs/m2_surveillance.md` : job `monitor_pipeline.py` (tâche Airflow `monitor_m2_pipeline`, exemple fourni), tables `serving.monitoring_metrics`, `serving.monitoring_latest` et `serving.monitoring_reference`, et quatre requêtes Grafana prêtes (état global, contrôles à traiter, délai de détection, PSI par feature).

## 5. Points d'attention
- Variables d'environnement lues par M2 : `POSTGRES_USER`, `POSTGRES_PASSWORD`, `MLFLOW_TRACKING_URI` (défaut `http://mlflow:5000`), `KAFKA_BOOTSTRAP_SERVERS`, `GOLD_PATH`, `ANALYTICS_JDBC_URL` ; liste complète dans `src/common/config.py`.
- Le port MLflow côté hôte est 5001 (5000 dans le réseau Docker).
- Latence de l'alerte Rouge mesurée : 31 à 63 s (`docs/m2_verification.md`) ; ne pas afficher « temps réel 30 s » dans les tableaux de bord.
- Les Gold sont un contrat partagé : voir `docs/data_contracts.md` §5.
