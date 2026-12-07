#!/bin/bash
# Rejoue de bout en bout la chaîne M2 et chronomètre chaque étape.
#
#   bash scripts/verify_m2_chain.sh            # chaîne complète
#   OUT_DIR=/tmp/verif bash scripts/verify_m2_chain.sh
#   bash scripts/verify_m2_chain.sh --help
#
# Prérequis : stack démarrée (minio, postgres, kafka, spark-master, spark-worker, binance-ingestor, mlflow),
# `bash scripts/init_analytics_db.sh` déjà exécuté. Un seul job Spark tourne à la fois (master limité à 1,5 Go).
# Sortie : $OUT_DIR/steps.tsv (étape, statut, secondes) + un log par étape + $OUT_DIR/latency.txt.
set -u

if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
  sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 0
fi

SPARK_CONTAINER="${SPARK_CONTAINER:-cs-spark-master}"
INGESTOR_CONTAINER="${INGESTOR_CONTAINER:-cs-binance-ingestor}"
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-cs-postgres}"
PG_USER="${PG_USER:-$(grep -E '^POSTGRES_USER=' .env 2>/dev/null | cut -d= -f2- | tr -d '"')}"
PG_DB="${PG_DB:-analytics_db}"
SYMBOL="${SYMBOL:-PEPEUSDT}"
OUT_DIR="${OUT_DIR:-data/_verif}"
SPEED_RUN_SECONDS="${SPEED_RUN_SECONDS:-480}"
SMALL_BATCH_TRADES="${SMALL_BATCH_TRADES:-8000}"
mkdir -p "$OUT_DIR"; : > "$OUT_DIR/steps.tsv"
SPARK="docker exec $SPARK_CONTAINER /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2"
APPS=/opt/spark-apps
GIT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

step() {  # step <nom> <commande...> : exécute, chronomètre, journalise
  local name="$1"; shift
  local t0; t0=$(date +%s)
  echo "== $name  [$(date -u +%H:%M:%S)]"
  "$@" > "$OUT_DIR/$name.log" 2>&1
  local rc=$? dt=$(( $(date +%s) - t0 ))
  local status="OK"; [ $rc -ne 0 ] && status="ECHEC(rc=$rc)"
  printf "%s\t%s\t%s\n" "$name" "$status" "$dt" >> "$OUT_DIR/steps.tsv"
  echo "   -> $status en ${dt}s"
}

psql_q() { docker exec "$POSTGRES_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }

echo "df: $(df -h / | tail -1 | awk '{print $4}') libres ; commit $GIT_COMMIT"

step 01_pytest              bash scripts/run_tests.sh
step 02_counts_avant        $SPARK $APPS/scripts/check_gold_counts.py
psql_q "select 'analytics.fact', count(*) from analytics.gold_fact_market_windows" > "$OUT_DIR/pg_avant.txt" 2>&1
step 03_batch_gold          $SPARK $APPS/src/lambda/batch_gold_job.py
step 04_prepare_ml          $SPARK $APPS/src/ml/prepare_training_data.py
step 05_train_pump_dump     docker exec -e GIT_COMMIT="$GIT_COMMIT" $SPARK_CONTAINER /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 $APPS/src/ml/train_pump_dump.py
step 06_train_volatility    docker exec -e GIT_COMMIT="$GIT_COMMIT" $SPARK_CONTAINER /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 $APPS/src/ml/train_volatility.py
step 07_promote_models      docker exec $SPARK_CONTAINER python3 $APPS/src/ml/promote_models.py

# --- Speed Layer + pump simulé (latence mesurée : alertes créées APRÈS l'injection uniquement)
echo "== 08_speed_et_demo  [$(date -u +%H:%M:%S)]"
T_START=$(date +%s)
docker cp scripts/simulate_pump_dump.py "$INGESTOR_CONTAINER:/tmp/" >/dev/null
docker cp scripts/demo_pump_dump.py "$INGESTOR_CONTAINER:/tmp/" >/dev/null
$SPARK $APPS/src/lambda/speed_streaming_job.py --warmup-minutes 60 --checkpoint-suffix "_verif$T_START" \
  --run-seconds "$SPEED_RUN_SECONDS" > "$OUT_DIR/08_speed.log" 2>&1 &
SPEED_PID=$!
GATE=0
for _ in $(seq 1 200); do   # attend 3 micro-batchs consécutifs de moins de SMALL_BATCH_TRADES trades
  N=$(grep '^\[SPEED\] batch' "$OUT_DIR/08_speed.log" 2>/dev/null | tail -3 | awk -v m="$SMALL_BATCH_TRADES" '{ if ($5+0 > 0 && $5+0 < m) n++ } END {print n+0}')
  [ "$N" -ge 3 ] && GATE=1 && break
  kill -0 $SPEED_PID 2>/dev/null || break
  sleep 3
done
T0=$(date +%s)
if [ "$GATE" = "1" ]; then
  docker exec -d "$INGESTOR_CONTAINER" python /tmp/demo_pump_dump.py --symbol "$SYMBOL" --duration 100
  LAT="non mesurée (aucune alerte après l'injection en 120 s)"
  for _ in $(seq 1 60); do
    R=$(psql_q "select extract(epoch from created_at)::bigint||'|'||risk_level||'|'||round(pump_score::numeric,2) from serving.realtime_alerts where symbol='$SYMBOL' and created_at > (to_timestamp($T0) at time zone 'UTC') order by created_at limit 1" 2>/dev/null)
    if [ -n "$R" ]; then LAT="$(( ${R%%|*} - T0 )) s (créée à +$(( ${R%%|*} - T0 )) s ; niveau et score : ${R#*|})"; break; fi
    sleep 2
  done
else
  LAT="non mesurée : le régime stable n'a pas été atteint"
fi
echo "injection epoch=$T0 ; latence : $LAT" > "$OUT_DIR/latency.txt"
wait $SPEED_PID; RC=$?
printf "%s\t%s\t%s\n" "08_speed_et_demo" "$([ $RC -eq 0 ] && echo OK || echo ECHEC\(rc=$RC\))" "$(( $(date +%s) - T_START ))" >> "$OUT_DIR/steps.tsv"
echo "   -> latence : $LAT"

step 09_reconcile           $SPARK $APPS/src/lambda/reconcile_gold_view.py
step 10_verify_reconcile    $SPARK $APPS/scripts/verify_lambda_reconciliation.py
step 11_cube                $SPARK $APPS/src/analytics/build_gold_cube.py
step 12_olap                $SPARK $APPS/src/analytics/run_olap_queries.py
step 13_sync_postgres       $SPARK $APPS/src/analytics/sync_gold_to_postgres.py
psql_q "select 'analytics.fact', count(*) from analytics.gold_fact_market_windows" > "$OUT_DIR/pg_apres_sync1.txt" 2>&1

# --- Idempotence : on relance batch + synchro, les comptes ne doivent pas bouger
step 14_counts_apres_run1   $SPARK $APPS/scripts/check_gold_counts.py
step 15_batch_gold_rerun    $SPARK $APPS/src/lambda/batch_gold_job.py
step 16_sync_rerun          $SPARK $APPS/src/analytics/sync_gold_to_postgres.py
psql_q "select 'analytics.fact', count(*) from analytics.gold_fact_market_windows" > "$OUT_DIR/pg_apres_sync2.txt" 2>&1
step 17_counts_apres_rerun  $SPARK $APPS/scripts/check_gold_counts.py

echo; echo "===== RÉSUMÉ ====="; column -t -s $'\t' "$OUT_DIR/steps.tsv"; cat "$OUT_DIR/latency.txt"
