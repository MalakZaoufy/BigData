#!/usr/bin/env bash
# Installe (une fois) matplotlib dans data/_pylib_plot, dossier monté dans les conteneurs Spark et ignoré par Git.
# Évite de modifier l'image Docker partagée. Les jobs ML l'ajoutent en FIN de sys.path (aucun paquet de l'image n'est masqué).
set -euo pipefail
CONTAINER="${SPARK_CONTAINER:-cs-spark-master}"
LIB=/opt/spark-apps/data/_pylib_plot
docker exec "$CONTAINER" sh -c "[ -d $LIB/matplotlib ] || pip install -q --no-cache-dir --target $LIB matplotlib"
docker exec -e PYTHONPATH="$LIB" "$CONTAINER" python3 -c "import matplotlib; print('matplotlib', matplotlib.__version__, 'OK')"
