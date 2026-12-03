#!/usr/bin/env bash
# Exécute la suite pytest DANS le conteneur cs-spark-master (jamais de Java/Spark local).
# pytest est installé une fois dans data/_pylib (dossier ignoré par Git, monté dans le conteneur),
# ce qui évite de modifier l'image Docker partagée.
# Usage : bash scripts/run_tests.sh [arguments pytest, ex. tests/test_features_engine.py -k zscore]
set -euo pipefail
CONTAINER="${SPARK_CONTAINER:-cs-spark-master}"
LIB=/opt/spark-apps/data/_pylib

docker exec "$CONTAINER" sh -c "[ -d $LIB/pytest ] || pip install -q --no-cache-dir --target $LIB pytest"

ARGS=("$@")
[ ${#ARGS[@]} -eq 0 ] && ARGS=(/opt/spark-apps/tests)

docker exec -w /opt/spark-apps \
  -e PYTHONPATH="$LIB:/opt/spark-apps/tests:/opt/spark-apps/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip" \
  -e PYSPARK_PYTHON=python3 \
  "$CONTAINER" python3 -m pytest -q -p no:cacheprovider "${ARGS[@]}"
