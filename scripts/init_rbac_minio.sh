#!/usr/bin/env bash
# ==============================================================================
# CryptoSentinel (Membre 3) — Configuration RBAC MinIO (S3 IAM Policies)
# Crée les utilisateurs `data_engineer` (RW lakehouse) et `compliance_analyst`
# (lecture seule Gold uniquement, Deny explicite sur Bronze/Silver/Quarantine).
# ==============================================================================
set -euo pipefail

if [ ! -f .env ]; then
  echo "[ERREUR] Fichier .env introuvable." >&2
  exit 1
fi
set -a && source .env && set +a

MINIO_CONTAINER="${MINIO_CONTAINER:-cs-minio}"
if ! docker ps --format '{{.Names}}' | grep -qx "$MINIO_CONTAINER"; then
  echo "[SKIP] MinIO ($MINIO_CONTAINER) n'est pas démarré. Relancer ce script dès que --profile core est actif."
  exit 0
fi

: "${RBAC_DATA_ENGINEER_PASSWORD:?Définir RBAC_DATA_ENGINEER_PASSWORD dans .env}"
: "${RBAC_COMPLIANCE_ANALYST_PASSWORD:?Définir RBAC_COMPLIANCE_ANALYST_PASSWORD dans .env}"

echo "[MINIO] Copie des politiques IAM JSON..."
docker cp scripts/minio_policies/compliance_analyst_ro.json "$MINIO_CONTAINER:/tmp/compliance_analyst_ro.json"
docker cp scripts/minio_policies/data_engineer_rw.json "$MINIO_CONTAINER:/tmp/data_engineer_rw.json"

echo "[MINIO] Application des politiques et comptes RBAC..."
docker exec \
  -e MINIO_ROOT_USER="$MINIO_ROOT_USER" \
  -e MINIO_ROOT_PASSWORD="$MINIO_ROOT_PASSWORD" \
  -e DE_PWD="$RBAC_DATA_ENGINEER_PASSWORD" \
  -e CA_PWD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" \
  "$MINIO_CONTAINER" /bin/sh -c '
set -e
mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc admin policy create local compliance-analyst-ro /tmp/compliance_analyst_ro.json
mc admin policy create local data-engineer-rw      /tmp/data_engineer_rw.json
mc admin user add local data_engineer      "$DE_PWD"
mc admin user add local compliance_analyst "$CA_PWD"
mc admin policy attach local data-engineer-rw      --user data_engineer      || true
mc admin policy attach local compliance-analyst-ro --user compliance_analyst || true
rm -f /tmp/compliance_analyst_ro.json /tmp/data_engineer_rw.json
'
echo "[OK] RBAC MinIO configuré (compliance_analyst = Gold RO uniquement, Bronze/Silver refusés)."
