#!/usr/bin/env bash
# ==============================================================================
# CryptoSentinel (Membre 3) — Déploiement RBAC idempotent sur 5 couches :
#   1. PostgreSQL (analytics_db RO pour compliance_analyst, compliance_db interdit)
#   2. Airflow    (data_engineer = Op, compliance_analyst = Viewer)
#   3. Grafana    (data_engineer = Editor, compliance_analyst = Viewer)
#   4. Superset   (data_engineer = Alpha, compliance_analyst = ComplianceAnalyst RO sans SQL Lab)
#   5. MinIO      (si cs-minio actif : compliance_analyst = Gold RO, Bronze Deny)
#
# Tous les mots de passe sont lus depuis .env (zéro secret en clair dans Git).
# ==============================================================================
set -euo pipefail

if [ ! -f .env ]; then
  echo "[ERREUR] Fichier .env introuvable." >&2
  exit 1
fi
set -a && source .env && set +a

: "${POSTGRES_USER:?Définir POSTGRES_USER dans .env}"
: "${GF_SECURITY_ADMIN_USER:?Définir GF_SECURITY_ADMIN_USER dans .env}"
: "${GF_SECURITY_ADMIN_PASSWORD:?Définir GF_SECURITY_ADMIN_PASSWORD dans .env}"
: "${RBAC_DATA_ENGINEER_PASSWORD:?Définir RBAC_DATA_ENGINEER_PASSWORD dans .env}"
: "${RBAC_COMPLIANCE_ANALYST_PASSWORD:?Définir RBAC_COMPLIANCE_ANALYST_PASSWORD dans .env}"

echo "=== 1/5 PostgreSQL RBAC ==="
docker exec -i cs-postgres psql -U "$POSTGRES_USER" -d compliance_db < sql/init_compliance_db.sql >/dev/null
docker exec -i cs-postgres psql -U "$POSTGRES_USER" -d postgres \
  -v de_pwd="$RBAC_DATA_ENGINEER_PASSWORD" \
  -v ca_pwd="$RBAC_COMPLIANCE_ANALYST_PASSWORD" \
  < sql/init_rbac_postgres.sql >/dev/null
echo "[OK] PostgreSQL : rôles data_engineer (RW analytics_db) et compliance_analyst (RO analytics_db, compliance_db révoqué)."

echo "=== 2/5 Airflow RBAC ==="
docker exec \
  -e DE_PWD="$RBAC_DATA_ENGINEER_PASSWORD" \
  -e CA_PWD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" \
  cs-airflow bash -c '
set -e
(airflow users create --username data_engineer --password "$DE_PWD" --firstname Data --lastname Engineer --role Op --email data_engineer@cryptosentinel.local || true) >/dev/null 2>&1
(airflow users create --username compliance_analyst --password "$CA_PWD" --firstname Compliance --lastname Analyst --role Viewer --email compliance_analyst@cryptosentinel.local || true) >/dev/null 2>&1
'
echo "[OK] Airflow : data_engineer (Op) et compliance_analyst (Viewer)."

echo "=== 3/5 Grafana RBAC ==="
python3 - <<'PY'
import base64, json, os, urllib.error, urllib.request

base_url = "http://localhost:3000"
auth = base64.b64encode(
    f"{os.environ['GF_SECURITY_ADMIN_USER']}:{os.environ['GF_SECURITY_ADMIN_PASSWORD']}".encode()
).decode()
headers = {"Authorization": f"Basic {auth}", "Content-Type": "application/json"}

def req(method, path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    r = urllib.request.Request(base_url + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")

users = [
    ("data_engineer", "Data Engineer", "data_engineer@cryptosentinel.local", os.environ["RBAC_DATA_ENGINEER_PASSWORD"], "Editor"),
    ("compliance_analyst", "Compliance Analyst", "compliance_analyst@cryptosentinel.local", os.environ["RBAC_COMPLIANCE_ANALYST_PASSWORD"], "Viewer"),
]

for login, name, email, pwd, role in users:
    st, body = req("GET", f"/api/users/lookup?loginOrEmail={login}")
    if st == 200:
        uid = body["id"]
        req("PUT", f"/api/admin/users/{uid}/password", {"password": pwd})
    else:
        st, body = req("POST", "/api/admin/users", {"name": name, "email": email, "login": login, "password": pwd})
        if st not in (200, 201):
            raise SystemExit(f"[ERREUR Grafana] Création {login}: {st} {body}")
        uid = body["id"]
    st, body = req("PATCH", f"/api/orgs/1/users/{uid}", {"role": role})
    if st != 200:
        raise SystemExit(f"[ERREUR Grafana] Rôle {role} pour {login}: {st} {body}")
print("[OK] Grafana : data_engineer (Editor) et compliance_analyst (Viewer).")
PY

echo "=== 4/5 Superset RBAC ==="
docker exec -i \
  -e DE_PWD="$RBAC_DATA_ENGINEER_PASSWORD" \
  -e CA_PWD="$RBAC_COMPLIANCE_ANALYST_PASSWORD" \
  cs-superset python - <<'PY'
import os
from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.dashboard import Dashboard

    # 1. Rôle ComplianceAnalyst : basé sur Gamma, lecture seule Gold + dashboard, sans SQL Lab ni écriture
    role_name = "ComplianceAnalyst"
    ca_role = security_manager.find_role(role_name)
    if ca_role is None:
        ca_role = security_manager.add_role(role_name)

    gamma = security_manager.find_role("Gamma")
    forbidden_perms = {"can_write", "can_delete", "can_add", "can_edit", "all_database_access", "all_datasource_access", "can_sqllab"}
    forbidden_views = {"SQLLab", "SqlLab", "SavedQuery", "Query", "Database", "RoleModelView", "UserDBModelView"}

    allowed_pvms = []
    for pvm in gamma.permissions:
        pname = pvm.permission.name if pvm.permission else ""
        vname = pvm.view_menu.name if pvm.view_menu else ""
        if pname in forbidden_perms or vname in forbidden_views:
            continue
        allowed_pvms.append(pvm)

    # Ajouter l'accès lecture seule UNIQUEMENT aux 3 vues Gold/Serving BI
    for tbl_name in ("v_market_windows_enriched", "v_realtime_alerts_export", "gx_quality_latest"):
        ds = db.session.query(SqlaTable).filter_by(table_name=tbl_name).first()
        if ds is not None and ds.perm:
            pvm = security_manager.find_permission_view_menu("datasource_access", ds.perm)
            if pvm is None:
                pvm = security_manager.add_permission_view_menu("datasource_access", ds.perm)
            if pvm not in allowed_pvms:
                allowed_pvms.append(pvm)

    ca_role.permissions = allowed_pvms

    # Associer le dashboard CryptoSentinel Executive & Compliance au rôle ComplianceAnalyst
    dash = db.session.query(Dashboard).filter_by(slug="cryptosentinel-executive-compliance").one_or_none()
    if dash is not None and ca_role not in dash.roles:
        dash.roles.append(ca_role)

    # 2. Utilisateurs Superset
    alpha = security_manager.find_role("Alpha")
    for uname, fname, lname, email, role, pwd in [
        ("data_engineer", "Data", "Engineer", "data_engineer@cryptosentinel.local", alpha, os.environ["DE_PWD"]),
        ("compliance_analyst", "Compliance", "Analyst", "compliance_analyst@cryptosentinel.local", ca_role, os.environ["CA_PWD"]),
    ]:
        user = security_manager.find_user(username=uname)
        if user is None:
            security_manager.add_user(uname, fname, lname, email, role, pwd)
        else:
            user.roles = [role]
            security_manager.update_user_auth_stat(user)
    db.session.commit()
    print("[OK] Superset : data_engineer (Alpha) et compliance_analyst (ComplianceAnalyst RO, sans SQL Lab).")
PY

echo "=== 5/5 MinIO RBAC ==="
bash scripts/init_rbac_minio.sh

echo "=============================================================================="
echo "[TERMINÉ] Politique RBAC CryptoSentinel appliquée."
