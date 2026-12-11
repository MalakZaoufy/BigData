#!/usr/bin/env bash
# Rejoue les scripts M2 et sauvegarde chaque sortie nettoyée dans docs/verification_logs/<script>.txt.
# Les jobs d'écriture (batch, cube, synchro Postgres, promotion) sont lancés DEUX fois, avec comptes avant/après.
# Usage : bash scripts/capture_verification_logs.sh [--help]     (variables : SPARK_CONTAINER, POSTGRES_CONTAINER, PG_USER, PG_DB, OUT)
set -u
if [ "${1:-}" = "--help" ]; then sed -n 2,4p "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
C="${SPARK_CONTAINER:-cs-spark-master}"; PGC="${POSTGRES_CONTAINER:-cs-postgres}"
PG_USER="${PG_USER:-$(grep -E '^POSTGRES_USER=' .env 2>/dev/null | cut -d= -f2- | tr -d '"')}"; PG_DB="${PG_DB:-analytics_db}"
OUT="${OUT:-docs/verification_logs}"; APPS=/opt/spark-apps; mkdir -p "$OUT"
SS=(/opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2)
PP="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"
clean() { grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (INFO|WARN) |^WARNING: |^Setting default log|^To adjust logging|^:: |^\s+(confs|found|\[SUCCESSFUL)|^Ivy |^The jars|^[a-z.-]+#[a-z0-9._-]+ ' | grep -viE 'password'; }
run() {  # run <fichier_log> <titre> <commande...> : ajoute titre, sortie nettoyée, code retour et durée
  local f="$OUT/$1.txt"; local t="$2"; shift 2; local s; s=$(date +%s)
  { echo "### $t   [$(date -u +%Y-%m-%dT%H:%M:%SZ)]"; "$@" 2>&1 | clean; echo "### rc=${PIPESTATUS[0]} durée=$(( $(date +%s) - s )) s"; echo; } >> "$f"
}
spark() { docker exec "$C" "${SS[@]}" "$APPS/$1" "${@:2}"; }
counts() { spark scripts/check_gold_counts.py | grep -E '^\[(COUNT|RESULT)\]'; }
pgq() { docker exec "$PGC" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
registry() { docker exec "$C" python3 -c "
import mlflow; from mlflow.tracking import MlflowClient
mlflow.set_tracking_uri('http://mlflow:5000'); c=MlflowClient()
for m in ('cryptosentinel_pump_dump','cryptosentinel_volatility'):
    print(m, sorted((int(v.version), v.current_stage, v.run_id[:8]) for v in c.search_model_versions(\"name='%s'\"%m)))"; }
rm -f "$OUT"/*.txt

# 0) --help de chaque script
for f in src/lambda/batch_gold_job.py src/lambda/speed_streaming_job.py src/lambda/reconcile_gold_view.py src/ml/prepare_training_data.py \
         src/ml/train_pump_dump.py src/ml/train_volatility.py src/ml/promote_models.py src/analytics/build_gold_cube.py \
         src/analytics/run_olap_queries.py src/analytics/sync_gold_to_postgres.py scripts/verify_lambda_reconciliation.py scripts/check_gold_counts.py; do
  run "help_$(basename "$f" .py)" "$f --help" docker exec -e PYTHONPATH="$PP" "$C" python3 "$APPS/$f" --help
done
run lint "ruff check" bash scripts/run_lint.sh
run pytest "pytest (conteneur Spark)" bash scripts/run_tests.sh

# 1) batch Gold : 2 lancements
run batch_gold_job "comptes avant" counts
run batch_gold_job "lancement 1" spark src/lambda/batch_gold_job.py
run batch_gold_job "comptes après lancement 1" counts
run batch_gold_job "lancement 2" spark src/lambda/batch_gold_job.py
run batch_gold_job "comptes après lancement 2 (doivent être identiques)" counts
# 2) préparation ML + entraînements
run prepare_training_data "lancement" spark src/ml/prepare_training_data.py
run train_pump_dump "lancement" docker exec -e GIT_COMMIT="$(git rev-parse --short HEAD)" "$C" "${SS[@]}" "$APPS/src/ml/train_pump_dump.py"
run train_volatility "lancement" docker exec -e GIT_COMMIT="$(git rev-parse --short HEAD)" "$C" "${SS[@]}" "$APPS/src/ml/train_volatility.py"
# 3) promotion : 2 lancements, versions du Registry avant/après
run promote_models "Registry avant" registry
run promote_models "lancement 1" docker exec "$C" python3 "$APPS/src/ml/promote_models.py"
run promote_models "Registry après lancement 1" registry
run promote_models "lancement 2" docker exec "$C" python3 "$APPS/src/ml/promote_models.py"
run promote_models "Registry après lancement 2 (doit être identique)" registry
# 4) cube : 2 lancements
run build_gold_cube "lancement 1" spark src/analytics/build_gold_cube.py
run build_gold_cube "comptes après lancement 1" counts
run build_gold_cube "lancement 2" spark src/analytics/build_gold_cube.py
run build_gold_cube "comptes après lancement 2 (doivent être identiques)" counts
run run_olap_queries "lancement" spark src/analytics/run_olap_queries.py
# 5) synchro Postgres : 2 lancements, comptes + doublons côté Postgres
SQLC="select 'fact', count(*) from analytics.gold_fact_market_windows union all select 'doublons', count(*) from (select asset_key,time_key,window_start from analytics.gold_fact_market_windows group by 1,2,3 having count(*)>1) d union all select 'index', count(*) from pg_indexes where schemaname='analytics'"
run sync_gold_to_postgres "lancement 1" spark src/analytics/sync_gold_to_postgres.py
run sync_gold_to_postgres "Postgres après lancement 1" pgq "$SQLC"
run sync_gold_to_postgres "lancement 2" spark src/analytics/sync_gold_to_postgres.py
run sync_gold_to_postgres "Postgres après lancement 2 (doit être identique)" pgq "$SQLC"
# 6) réconciliation + vérification
run reconcile_gold_view "lancement" spark src/lambda/reconcile_gold_view.py
run verify_lambda_reconciliation "lancement" spark scripts/verify_lambda_reconciliation.py
# 7) Speed Layer : 150 s (charge les modèles Production via registry_loader)
run speed_streaming_job "lancement 150 s, checkpoint neuf" spark src/lambda/speed_streaming_job.py --warmup-minutes 60 --checkpoint-suffix "_logs$(date +%s)" --run-seconds 150
run check_gold_counts "comptes finaux" counts
echo "terminé : $OUT"
