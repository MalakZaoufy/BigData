#!/usr/bin/env bash
# Rejoue la surveillance deux fois (avec reconstruction de la référence) et sauvegarde la sortie dans docs/verification_logs/monitor_pipeline.txt.
# Preuve : la référence garde le même nombre de classes ; chaque relevé AJOUTE un jeu de contrôles (historique), il ne duplique rien d'autre.
# Usage : bash scripts/capture_monitoring_logs.sh [--help]   (variables : SPARK_CONTAINER, POSTGRES_CONTAINER, PG_USER, PG_DB)
set -u
if [ "${1:-}" = "--help" ]; then sed -n 2,4p "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
C="${SPARK_CONTAINER:-cs-spark-master}"; PGC="${POSTGRES_CONTAINER:-cs-postgres}"
PG_USER="${PG_USER:-$(grep -E '^POSTGRES_USER=' .env 2>/dev/null | cut -d= -f2- | tr -d '"')}"; PG_DB="${PG_DB:-analytics_db}"
OUT=docs/verification_logs/monitor_pipeline.txt; : > "$OUT"
clean() { grep -E '^(STATUT|OK|WARN|CRIT|NO_DATA|\[MONITOR\])|Traceback|Error' ; }
pgq() { docker exec "$PGC" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
state() { pgq "select 'reference_classes', count(*) from serving.monitoring_reference union all select 'releves', count(distinct ts) from serving.monitoring_metrics union all select 'lignes_releve_max', max(n) from (select count(*) n from serving.monitoring_metrics group by ts) t"; }
for i in 1 2; do
  { echo "### relevé $i (--refresh-reference)   [$(date -u +%Y-%m-%dT%H:%M:%SZ)]"
    docker exec "$C" /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/observability/monitor_pipeline.py --refresh-reference 2>&1 | clean
    echo "### état Postgres après le relevé $i"; state; echo; } >> "$OUT"
done
echo "terminé : $OUT"
