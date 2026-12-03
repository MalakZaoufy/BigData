#!/usr/bin/env bash
# Crée (idempotent) la base analytics_db et les schémas `serving` (Grafana) et `analytics` (Superset).
# Pourquoi une base dédiée : isole les tables servies à la BI des bases techniques (airflow_db, mlflow_db...).
set -euo pipefail
PG="${PG_CONTAINER:-cs-postgres}"
USER_PG="$(docker exec "$PG" printenv POSTGRES_USER)"
docker exec "$PG" psql -U "$USER_PG" -d postgres -tc "SELECT 1 FROM pg_database WHERE datname='analytics_db'" | grep -q 1 \
  || docker exec "$PG" psql -U "$USER_PG" -d postgres -c "CREATE DATABASE analytics_db"
docker exec "$PG" psql -U "$USER_PG" -d analytics_db -c "CREATE SCHEMA IF NOT EXISTS serving; CREATE SCHEMA IF NOT EXISTS analytics;"
echo "analytics_db prête (schémas serving, analytics)."
