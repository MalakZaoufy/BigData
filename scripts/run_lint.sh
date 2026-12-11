#!/usr/bin/env bash
# Lint (ruff) des fichiers M2 dans le conteneur Spark ; ruff est installé hors image dans data/_pylib_lint (gitignoré).
set -u
C="${SPARK_CONTAINER:-cs-spark-master}"
if [ "${1:-}" = "--help" ]; then echo "usage: run_lint.sh   (variable SPARK_CONTAINER, défaut cs-spark-master)"; exit 0; fi
docker exec "$C" sh -c 'python3 -m ruff --version >/dev/null 2>&1 || pip install -q --target /opt/spark-apps/data/_pylib_lint ruff >/dev/null 2>&1'
docker exec -e PYTHONPATH=/opt/spark-apps/data/_pylib_lint -w /opt/spark-apps "$C" python3 -m ruff check --no-cache --config scripts/ruff.toml \
  src/common src/lambda src/ml src/analytics tests \
  scripts/check_gold_counts.py scripts/demo_pump_dump.py scripts/verify_lambda_reconciliation.py
