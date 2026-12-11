#!/usr/bin/env bash
# ==============================================================================
# CryptoSentinel (Membre 3) — Batterie automatisée de tests de sécurité RBAC
# Vérifie les accès POSITIFS (autorisés) et NÉGATIFS (refusés) pour compliance_analyst.
# ==============================================================================
set -euo pipefail

if [ ! -f .env ]; then
  echo "[ERREUR] Fichier .env introuvable." >&2
  exit 1
fi
set -a && source .env && set +a

: "${RBAC_COMPLIANCE_ANALYST_PASSWORD:?Définir RBAC_COMPLIANCE_ANALYST_PASSWORD dans .env}"

PASS=0
FAIL=0

ok()   { echo "  [PASS] $1"; PASS=$((PASS + 1)); }
fail() { echo "  [FAIL] $1"; FAIL=$((FAIL + 1)); }

echo "================ TESTS DE SÉCURITÉ RBAC (compliance_analyst) ================"

# 1. PostgreSQL POSITIF : lecture Gold analytics_db autorisée
if docker exec -e PGPASSWORD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" cs-postgres \
    psql -U compliance_analyst -d analytics_db -tAc "SELECT count(*) FROM analytics.gold_fact_market_windows;" >/dev/null 2>&1; then
  ok "PostgreSQL : compliance_analyst peut lire analytics.gold_fact_market_windows (Gold RO)."
else
  fail "PostgreSQL : compliance_analyst devrait pouvoir lire analytics.gold_fact_market_windows."
fi

# 2. PostgreSQL NÉGATIF : connexion à compliance_db (PII traders_simules) REFUSÉE
if docker exec -e PGPASSWORD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" cs-postgres \
    psql -U compliance_analyst -d compliance_db -tAc "SELECT * FROM traders_simules LIMIT 1;" >/dev/null 2>&1; then
  fail "PostgreSQL : compliance_analyst a pu accéder à compliance_db (PII) !"
else
  ok "PostgreSQL : accès compliance_db (PII traders_simules) bien REFUSÉ à compliance_analyst."
fi

# 3. PostgreSQL NÉGATIF : écriture/suppression dans analytics_db REFUSÉE
if docker exec -e PGPASSWORD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" cs-postgres \
    psql -U compliance_analyst -d analytics_db -tAc "DELETE FROM analytics.gold_fact_market_windows WHERE false;" >/dev/null 2>&1; then
  fail "PostgreSQL : compliance_analyst a un droit DELETE sur analytics_db !"
else
  ok "PostgreSQL : écriture/DELETE sur analytics_db bien REFUSÉE à compliance_analyst."
fi

# 4. Grafana POSITIF + NÉGATIF : lecture dashboards HTTP 200, création/édition HTTP 403
GF_READ=$(curl -s -o /dev/null -w "%{http_code}" -u "compliance_analyst:${RBAC_COMPLIANCE_ANALYST_PASSWORD}" "http://localhost:3000/api/search?type=dash-db")
if [ "$GF_READ" = "200" ]; then
  ok "Grafana : compliance_analyst (Viewer) lit les dashboards (HTTP 200)."
else
  fail "Grafana : lecture dashboards échouée pour compliance_analyst (HTTP $GF_READ)."
fi

GF_WRITE=$(curl -s -o /dev/null -w "%{http_code}" -X POST -H "Content-Type: application/json" \
  -u "compliance_analyst:${RBAC_COMPLIANCE_ANALYST_PASSWORD}" \
  -d '{"dashboard":{"title":"Unauthorized Test"},"overwrite":false}' \
  "http://localhost:3000/api/dashboards/db")
if [ "$GF_WRITE" = "403" ]; then
  ok "Grafana : création/modification de dashboard bien REFUSÉE à compliance_analyst (HTTP 403)."
else
  fail "Grafana : création de dashboard non bloquée (HTTP $GF_WRITE attendu 403)."
fi

# 5. Airflow RBAC : compliance_analyst = Viewer (pas de déclenchement DAG ni lecture Connections)
if docker exec cs-airflow python3 - <<'PY'
from airflow.www.app import cached_app
app = cached_app()
with app.app_context():
    sm = app.appbuilder.sm
    u = sm.find_user(username="compliance_analyst")
    assert u is not None, "Utilisateur compliance_analyst introuvable"
    roles = [r.name for r in u.roles]
    assert roles == ["Viewer"], f"Rôle inattendu: {roles}"
    perms = {(p.permission.name, p.view_menu.name) for r in u.roles for p in r.permissions}
    assert ("can_create", "DAG Runs") not in perms, "Viewer ne doit pas pouvoir créer de DAG Runs"
    assert ("can_read", "Connections") not in perms, "Viewer ne doit pas lire les Connections/secrets"
PY
then
  ok "Airflow : compliance_analyst est Viewer (lecture seule, sans déclenchement DAG ni accès Connections)."
else
  fail "Airflow : vérification des permissions Viewer échouée."
fi

# 6. Superset RBAC : ComplianceAnalyst RO Gold, sans SQL Lab ni all_database_access
if docker exec cs-superset python - <<'PY'
from superset.app import create_app
app = create_app()
with app.app_context():
    from superset import security_manager
    u = security_manager.find_user(username="compliance_analyst")
    assert u is not None, "Utilisateur compliance_analyst introuvable"
    roles = [r.name for r in u.roles]
    assert roles == ["ComplianceAnalyst"], f"Rôle inattendu: {roles}"
    perms = {(p.permission.name, p.view_menu.name) for r in u.roles for p in r.permissions}
    assert ("can_sqllab", "Superset") not in perms, "ComplianceAnalyst ne doit pas avoir accès SQL Lab"
    assert ("all_database_access", "all_database_access") not in perms, "ComplianceAnalyst ne doit pas avoir all_database_access"
    ds_perms = [v for (p, v) in perms if p == "datasource_access"]
    assert len(ds_perms) >= 3, f"Accès Gold attendu (>=3 vues), trouvé: {ds_perms}"
PY
then
  ok "Superset : compliance_analyst a accès RO aux 3 vues Gold/Serving et est bloqué sur SQL Lab / autres bases."
else
  fail "Superset : vérification des permissions ComplianceAnalyst échouée."
fi

# 7. MinIO (optionnel si cs-minio actif)
if docker ps --format '{{.Names}}' | grep -qx "cs-minio"; then
  if docker exec -e CA_PWD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" cs-minio /bin/sh -c \
      'mc alias set ca_test http://localhost:9000 compliance_analyst "$CA_PWD" >/dev/null && mc ls ca_test/lakehouse/gold/ >/dev/null 2>&1'; then
    ok "MinIO : compliance_analyst peut lister lakehouse/gold/."
  else
    fail "MinIO : lecture lakehouse/gold/ refusée à compliance_analyst."
  fi
  if docker exec -e CA_PWD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" cs-minio /bin/sh -c \
      'mc ls ca_test/lakehouse/bronze/ >/dev/null 2>&1'; then
    fail "MinIO : compliance_analyst a pu lister lakehouse/bronze/ !"
  else
    ok "MinIO : accès lakehouse/bronze/ bien REFUSÉ (Access Denied) à compliance_analyst."
  fi
else
  echo "  [INFO] MinIO (cs-minio) arrêté : test S3 Gold/Bronze à rejouer lors de l'intégration --profile core."
fi

echo "=============================================================================="
echo "RÉSULTAT RBAC : $PASS PASS | $FAIL FAIL"
[ "$FAIL" -eq 0 ]
