#!/usr/bin/env bash
# ==============================================================================
# CryptoSentinel (Membre 3) — Initialisation idempotente des pools & connexions Airflow.
# Les identifiants sont lus directement depuis l'environnement du conteneur cs-airflow
# (injectés depuis .env) : aucun secret n'est écrit en clair dans ce script.
# ==============================================================================
set -euo pipefail

CONTAINER="${AIRFLOW_CONTAINER:-cs-airflow}"

echo "[AIRFLOW] Création du pool spark_pool (1 slot — protection RAM Spark)..."
docker exec "$CONTAINER" airflow pools set spark_pool 1 "Un seul job Spark a la fois (contrainte RAM cluster)"

echo "[AIRFLOW] Configuration des connexions (spark_default, minio_s3, postgres_compliance, postgres_analytics)..."
docker exec "$CONTAINER" bash -c '
set -euo pipefail

# 1. Spark Standalone Master
airflow connections delete spark_default >/dev/null 2>&1 || true
airflow connections add spark_default \
  --conn-type spark \
  --conn-host "spark://spark-master" \
  --conn-port 7077

# 2. MinIO S3 (Lakehouse Delta)
airflow connections delete minio_s3 >/dev/null 2>&1 || true
airflow connections add minio_s3 \
  --conn-type aws \
  --conn-login "${MINIO_ROOT_USER}" \
  --conn-password "${MINIO_ROOT_PASSWORD}" \
  --conn-extra "{\"endpoint_url\": \"http://minio:9000\", \"region_name\": \"us-east-1\"}"

# 3. PostgreSQL — compliance_db (source métier M1)
airflow connections delete postgres_compliance >/dev/null 2>&1 || true
airflow connections add postgres_compliance \
  --conn-type postgres \
  --conn-host postgres \
  --conn-port 5432 \
  --conn-schema compliance_db \
  --conn-login "${POSTGRES_USER}" \
  --conn-password "${POSTGRES_PASSWORD}"

# 4. PostgreSQL — analytics_db (étoile Gold + serving M2/M3)
airflow connections delete postgres_analytics >/dev/null 2>&1 || true
airflow connections add postgres_analytics \
  --conn-type postgres \
  --conn-host postgres \
  --conn-port 5432 \
  --conn-schema analytics_db \
  --conn-login "${POSTGRES_USER}" \
  --conn-password "${POSTGRES_PASSWORD}"
'

echo "[OK] Pool spark_pool et 4 connexions Airflow configurés avec succès."
