#!/usr/bin/env bash
# ==============================================================================
# CryptoSentinel (Membre 3) — Export versionnable du dashboard Apache Superset
# Exporte vers dashboards/superset/cryptosentinel_executive_compliance.zip et
# vérifie qu'aucun mot de passe en clair n'est présent dans l'archive.
# ==============================================================================
set -euo pipefail

CONTAINER="${SUPERSET_CONTAINER:-cs-superset}"
OUT_FILE="dashboards/superset/cryptosentinel_executive_compliance.zip"
CONTAINER_OUT="/app/dashboards/cryptosentinel_executive_compliance.zip"

echo "[SUPERSET] Export des dashboards vers $OUT_FILE ..."
docker exec "$CONTAINER" superset export-dashboards -f "$CONTAINER_OUT"

echo "[SECURITY] Vérification anti-secret sur $OUT_FILE ..."
python3 - "$OUT_FILE" <<'PY'
import sys, zipfile

zip_path = sys.argv[1]
forbidden = []
try:
    with open(".env", "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                if any(w in k.upper() for w in ("PASS", "SECRET", "SALT")) and len(v.strip()) >= 6:
                    forbidden.append((k, v.strip()))
except OSError:
    pass

with zipfile.ZipFile(zip_path, "r") as zf:
    names = zf.namelist()
    for name in names:
        content = zf.read(name).decode("utf-8", errors="ignore")
        for k, v in forbidden:
            if v in content:
                raise SystemExit(f"[ERREUR SÉCURITÉ] Secret '{k}' détecté dans {name} ! Export bloqué.")
    print(f"[OK] Archive valide ({len(names)} fichiers), aucun secret en clair détecté.")

import os, shutil
export_dir = "dashboards/superset/export"
if os.path.exists(export_dir):
    shutil.rmtree(export_dir)
os.makedirs(export_dir, exist_ok=True)
with zipfile.ZipFile(zip_path, "r") as zf:
    for info in zf.infolist():
        if info.is_dir():
            continue
        parts = info.filename.split("/", 1)
        rel = parts[1] if len(parts) == 2 else parts[0]
        target = os.path.join(export_dir, rel)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with zf.open(info) as src, open(target, "wb") as dst:
            dst.write(src.read())
print(f"[OK] Fichiers YAML décompressés dans {export_dir}/ (versionnables dans Git malgré *.zip dans .gitignore).")
PY
