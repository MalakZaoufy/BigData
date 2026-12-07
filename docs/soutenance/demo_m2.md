# Démo M2 : script minute par minute (minutes 4 à 6 de la démo)

Objectif : montrer, en trois minutes, qu'un pump simulé produit une alerte Rouge de bout en bout (Kafka, features, modèle, Postgres), puis les modèles promus et le cube. Dire la vérité sur la latence (31 à 63 s sur 4 mesures).

## Avant la soutenance (T−15 min)

```bash
cd "/Users/zakiii/Big Data /BigData"
set -a; . ./.env; set +a                      # fournit POSTGRES_USER (rien n'est affiché)
docker ps --format '{{.Names}}' | grep -E 'cs-(spark-master|spark-worker|kafka|minio|postgres|mlflow|binance-ingestor)'   # 7 lignes attendues
docker cp scripts/simulate_pump_dump.py cs-binance-ingestor:/tmp/ && docker cp scripts/demo_pump_dump.py cs-binance-ingestor:/tmp/
# Speed Layer en arrière-plan (log dans data/_speed_demo.log), à lancer au moins 10 minutes avant :
docker exec -d cs-spark-master sh -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/lambda/speed_streaming_job.py --warmup-minutes 60 > /opt/spark-apps/data/_speed_demo.log 2>&1'
# Prêt quand les micro-batchs sont petits et réguliers (3 lignes de moins de 40 000 trades) :
docker exec cs-spark-master grep '^\[SPEED\] batch' /opt/spark-apps/data/_speed_demo.log | tail -3
```
Ouvrir dans des onglets : http://localhost:8081 (Spark UI), http://localhost:5001/#/models (MLflow). Ne rien faire tourner d'autre côté Spark (un seul job à la fois). Ne pas lancer Airflow, Kafka Connect ni Kafka UI.

## Déroulé

| Temps | Action | Commande ou écran | À dire |
|---|---|---|---|
| 4:00 | Montrer que le Speed Layer tourne | Onglet Spark UI, application `CryptoSentinel-Speed-Layer` ; puis `docker exec cs-spark-master tail -3 /opt/spark-apps/data/_speed_demo.log` | « Le Speed Layer lit Kafka toutes les 10 secondes ; chaque micro-batch recalcule les minutes touchées avec la même fonction de features que le batch. » |
| 4:20 | Lancer le pump simulé (note l'heure) | `docker exec -d cs-binance-ingestor python /tmp/demo_pump_dump.py --symbol PEPEUSDT --duration 100` | « J'injecte dans Kafka un pump soutenu sur PEPE, au prix réel du marché : volume en hausse, achats dominants, puis un dump. » |
| 4:25 | Suivre l'arrivée de l'alerte | `for i in $(seq 1 12); do docker exec cs-postgres psql -U "$POSTGRES_USER" -d analytics_db -tAc "select to_char(created_at,'HH24:MI:SS'), symbol, risk_level, round(pump_score::numeric,2), reason from serving.realtime_alerts order by created_at desc limit 2"; echo ---; sleep 10; done` | Pendant l'attente, expliquer la règle : Rouge si score ≥ 0,7 ou règle z-volume > 3 et achats > 70 % avec +3 % en 5 min. |
| 5:20 | Lire l'alerte | La ligne la plus récente : niveau `Rouge`, symbole `PEPEUSDT`, score, raison | « L'alerte est apparue environ une demi-minute à une minute après le début du pump. Sur quatre mesures : 33, 31, 46 et 63 secondes ; notre cible de 30 secondes n'est pas atteinte, parce qu'un micro-batch dure plus que son intervalle. » |
| 5:30 | Registry MLflow | Onglet `http://localhost:5001/#/models` : `cryptosentinel_pump_dump` (v1 Production, v2 à v5 Staging) | « Un nouveau modèle n'est promu que s'il bat strictement l'actuel ; les versions suivantes, à PR-AUC égale (0,568), restent en Staging. » |
| 5:50 | Cube OLAP | Capture `docs/screenshots/06_cube_olap_q1.png` (la requête live prend environ 45 s) | « Les memecoins concentrent le plus d'alertes (1,4 % des fenêtres) et ont une volatilité trois fois supérieure aux grandes capitalisations. » |
| 6:00 | Fin | | |

## Plan B

| Incident | Réaction |
|---|---|
| Pas d'alerte après 90 s | Dire « le délai varie entre 31 et 63 s, parfois plus quand la machine est chargée » ; montrer `docs/screenshots/04_alerte_rouge_pump_dump.png` et la dernière alerte déjà en base (`... limit 3`). |
| Spark UI ou MLflow inaccessible | Utiliser les captures `03_spark_ui_speed_layer.png`, `02_mlflow_registry_production.png`, `01_mlflow_comparaison_runs.png`. |
| Le Speed Layer a planté | Ne pas le relancer en direct (warm-up long) : montrer `04_alerte_rouge_pump_dump.png`, `05_reconciliation_verify.png` et expliquer ; les résultats de référence sont dans `docs/verification_logs/`. |
| Postgres injoignable | Montrer `docs/screenshots/04_alerte_rouge_pump_dump.txt`. |
| Le pump ne déclenche rien | Vérifier `--duration 100` (une durée de 16 s ne déclenche pas d'alerte : c'est attendu, à expliquer). |

## Après la démo
`docker exec cs-spark-master pkill -f speed_streaming_job` (arrête le job) ; les alertes restent dans `serving.realtime_alerts`.
