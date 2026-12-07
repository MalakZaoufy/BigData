# Surveillance du pipeline M2

Un job (`src/observability/monitor_pipeline.py`) mesure la santé du pipeline, classe chaque mesure en **OK / WARN / CRIT / NO_DATA** et l'enregistre dans Postgres. Aucun service supplémentaire : Grafana (M3) lit directement les tables. Les fichiers de `monitoring/` et `dashboards/` (M3) ne sont pas modifiés.

## Lancer

```bash
# un relevé (affiche le tableau et écrit dans Postgres)
docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/observability/monitor_pipeline.py
# options utiles : --no-jdbc (affichage seul), --refresh-reference, --loop-seconds 300 --runs 12, --fail-on-crit (code de sortie 2), --help
```
Un relevé dure environ 25 s. Les seuils sont des valeurs de départ, réglables par options (`--fresh-warn`, `--delay-crit`, `--psi-warn`, etc.).

## Contrôles

| Contrôle | Mesure | WARN / CRIT | Source |
|---|---|---|---|
| `data_freshness_min` (par symbole) | retard de la dernière fenêtre servie, en minutes | 5 / 15 | `serving.latest_windows` |
| `alert_delay_p95_s` | p95 du délai création de l'alerte − début de la minute, alertes en direct sur 24 h | 120 / 180 s | `serving.realtime_alerts` |
| `alerts_24h`, `red_alerts_24h` | volumes (information) | – | idem |
| `batch_watermark_lag_h` | retard du dernier run batch | 24 / 72 h | Delta `_batch_watermark` |
| `speed_duplicates` | doublons `(symbol, window_start)` | 1 / 1 | Delta `gold_speed_windows` |
| `symbols_covered_30m` | symboles vus dans les 30 dernières minutes | < 7 / < 4 | idem |
| `max_null_rate` | taux maximal de nuls parmi les features | 20 % / 50 % | idem |
| `feature_psi` (par feature) et `max_feature_psi` | dérive (PSI) du direct par rapport au train réel, 10 classes par quantiles | 0,1 / 0,25 | référence `serving.monitoring_reference` |
| `model_production_age_days` | ancienneté de la version Production | 30 / 90 jours | MLflow |

Précisions de méthode :
- Le **délai d'alerte** exclut les alertes « rejouées » au démarrage du job (relecture du warm-up Kafka), créées bien après leur minute ; seuil `--live-delay-max 300` s (valeur heuristique). Le délai inclut jusqu'à 60 s de durée de la minute elle-même : ce n'est pas la latence d'un pump mesurée par le script de démo (31 à 63 s).
- Le **PSI** ne s'évalue qu'avec au moins 200 fenêtres récentes, sinon `NO_DATA` (pas de faux « OK »). La référence est le train réel (hors épisodes synthétiques), échantillonné à 20 % ; elle est reconstruite avec `--refresh-reference`. Repères usuels : < 0,1 stable, 0,1 à 0,25 modéré, > 0,25 fort.
- Un contrôle qui plante devient une ligne `check_error` en CRIT : la surveillance ne s'arrête jamais en silence.
- Historique : chaque relevé ajoute 26 lignes à `serving.monitoring_metrics` ; purge à 30 jours.

## Tables

- `serving.monitoring_metrics(ts, check_name, scope, value, status, warn_threshold, crit_threshold, detail)` : historique.
- `serving.monitoring_latest` : vue du dernier relevé par `(check_name, scope)`.
- `serving.monitoring_reference(feature, bin_idx, hi, expected_pct, built_at)` : distribution de référence.

## Requêtes Grafana (testées sur la base réelle ; à placer par M3)

```sql
-- Stat : état global (une ligne par statut)
SELECT status, count(*) AS controles FROM serving.monitoring_latest GROUP BY status;
-- Table : contrôles à traiter en premier
SELECT check_name, scope, status, round(value::numeric,3) AS valeur, detail FROM serving.monitoring_latest
ORDER BY CASE status WHEN 'CRIT' THEN 0 WHEN 'WARN' THEN 1 WHEN 'NO_DATA' THEN 2 ELSE 3 END, check_name, scope;
-- Série : délai de détection (p95)
SELECT ts AS "time", value FROM serving.monitoring_metrics WHERE check_name = 'alert_delay_p95_s' AND $__timeFilter(ts) ORDER BY ts;
-- Barres : PSI par feature
SELECT scope AS feature, value AS psi FROM serving.monitoring_latest WHERE check_name = 'feature_psi' ORDER BY value DESC;
```
Seuils de couleur conseillés : `value` du délai 120 (orange) et 180 (rouge) ; PSI 0,1 et 0,25 ; fraîcheur 5 et 15 min.

## Airflow (exemple, à placer dans `dags/` par M3)

```python
monitor = BashOperator(task_id="monitor_m2_pipeline", pool="spark_pool", execution_timeout=timedelta(minutes=5),
    bash_command="docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m "
                 "--executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/observability/monitor_pipeline.py --fail-on-crit")
```
Fréquence conseillée : toutes les 5 à 10 minutes. Attention : Spark n'a que 2 cœurs, un relevé ne peut pas tourner pendant un autre job Spark (dont le Speed Layer). Pour une surveillance en continu avec le Speed Layer actif, il faudrait soit un cœur réservé, soit une version sans Spark (requêtes Postgres seulement) : voir les perspectives.

## Ce que la surveillance a déjà trouvé (relevés du 2026-12-06)

1. **Table de service vide** : `serving.latest_windows` contenait 0 ligne après un arrêt du Speed Layer, car la copie JDBC faisait « truncate puis insert » en deux temps. Corrigé : écriture dans une table tampon puis remplacement en une seule transaction (`DELETE` + `INSERT`), les lecteurs voient l'ancien contenu jusqu'au commit. Vérifié : après un arrêt du job, la table garde 562 lignes (`docs/verification_logs/speed_streaming_job_atomic_refresh.txt`).
2. **Délai d'alerte faussé par les rejeux** : sans filtre, le p95 valait 2 470 s à cause d'alertes rejouées ; avec le filtre, 118 s (p50 56 s sur 14 alertes en direct, 11 rejouées exclues).
3. **Batch en retard (CRIT)** : le watermark est au 2026-12-03 14:58, soit environ 80 h de retard : le batch ne reçoit pas de nouvelles données Silver. C'est un état réel, pas un faux positif.
4. **Dérive forte (CRIT)** sur `realized_vol_15m` (PSI 2,70), `return_15m` (0,65), `return_5m` (0,54), `return_1m` (0,36), `vwap_deviation` (0,30) ; modérée sur `trade_count_ratio` (0,18) et `buy_pressure_ratio` (0,16). Diagnostic : la volatilité médiane réalisée de BTC est d'environ 3,2e-4 dans le train réel, 19,9e-4 sur les données batch du 30 novembre au 3 décembre et 13,6e-4 sur le speed des dernières 24 h. Les pumps simulés ne touchent que PEPE : ils n'expliquent pas l'écart sur BTC. **Cause non établie** : régime de marché plus agité en décembre, ou écart de nature entre les bougies historiques du train et les barres construites depuis les trades (training-serving skew). À vérifier avant de réentraîner : comparer, sur la même période, bougies Binance et barres issues des trades.
