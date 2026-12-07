"""Vérifie que les noms cités dans la documentation M2 existent : fichiers, tables Postgres/Delta, colonnes, identifiants.

Entrées : docs/*.md de M2 (+ docs/rapport, docs/soutenance), data/_gold_schemas.json (scripts/dump_gold_schemas.py) et Postgres.
Sortie : liste des références introuvables ; code retour 1 s'il y en a (les « à revoir » sont des identifiants inconnus, à vérifier à la main).

  python3 scripts/check_doc_consistency.py [--docs fichier.md ...]
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
DEFAULT_DOCS = ["docs/m2_*.md", "docs/pr_m2_analytics_ml.md", "docs/contribution_m2.md", "docs/compte_rendu_m2_sources.md",
                "docs/rapport/*.md", "docs/soutenance/*.md"]
EXT = (".py", ".sh", ".sql", ".md", ".png", ".txt", ".tsv", ".json", ".yml", ".yaml", ".patch", ".toml")
SKIP_PATH = ("data/", "s3a://", "http", "/opt/", "/tmp/", "~", "<", "*", "{", "$")


def psql(sql, user, db):
    cmd = ["docker", "exec", "cs-postgres", "psql", "-U", user, "-d", db, "-tAc", sql]
    return [l.strip() for l in subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.splitlines() if l.strip()]


def env_value(key):
    for l in open(os.path.join(ROOT, ".env"), encoding="utf-8"):
        if l.startswith(key + "="):
            return l.split("=", 1)[1].strip().strip('"')
    return ""


def tracked_basenames():
    """Noms de tous les fichiers suivis par Git (pour les références sans dossier, ex. bronze_to_silver.py)."""
    out = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    return {os.path.basename(p) for p in out}


def mlflow_metric_names():
    """Noms de métriques des runs MLflow (si le conteneur Spark est joignable)."""
    code = ("import mlflow;from mlflow.tracking import MlflowClient as C;mlflow.set_tracking_uri('http://mlflow:5000');c=C();"
            "print(' '.join(sorted({k for e in c.search_experiments() for r in c.search_runs([e.experiment_id],max_results=200) for k in list(r.data.metrics)+list(r.data.params)})))")
    r = subprocess.run(["docker", "exec", "cs-spark-master", "python3", "-c", code], capture_output=True, text=True)
    return set(r.stdout.split())


# noms proposés dans docs/m2_integration_m3.md (tâches Airflow) et fonctions MLflow citées : n'existent pas dans le code M2 par construction
PROPOSED = {"reconcile_lambda_gold", "build_analytics_cube", "train_pump_dump_model", "train_volatility_model", "evaluate_and_promote_mlflow",
            "refresh_serving_tables", "monitor_m2_pipeline", "row_number", "load_model", "spark_pool", "batch_gold", "prepare_training_data"}


def repo_words():
    """Tous les mots présents dans le code, le SQL, la config : l'univers des identifiants légitimes."""
    words = set()
    for pat in ("src/**/*.py", "scripts/**/*.py", "scripts/**/*.sh", "sql/*.sql", "tests/*.py", "docker-compose.yml", ".env", "docs/data_contracts.md"):
        for f in glob.glob(os.path.join(ROOT, pat), recursive=True):
            words |= set(re.findall(r"[A-Za-z_][A-Za-z0-9_.\-]*", open(f, encoding="utf-8", errors="ignore").read()))
    return words


def main():
    ap = argparse.ArgumentParser(description="Contrôle automatique des noms (fichiers, tables, colonnes) cités dans la documentation M2.")
    ap.add_argument("--docs", nargs="*", help="fichiers à contrôler (défaut : documentation M2)")
    args = ap.parse_args()
    files = sorted({f for p in (args.docs or DEFAULT_DOCS) for f in glob.glob(os.path.join(ROOT, p))})
    user, db = env_value("POSTGRES_USER"), "analytics_db"
    pg_cols = {}
    for row in psql("select table_schema||'.'||table_name||'|'||column_name from information_schema.columns where table_schema in ('serving','analytics')", user, db):
        t, c = row.split("|")
        pg_cols.setdefault(t, set()).add(c)
    delta = json.load(open(os.path.join(ROOT, "data/_gold_schemas.json"), encoding="utf-8"))
    all_cols = set().union(*pg_cols.values()) | {c for v in delta.values() for c in v}
    known = repo_words() | all_cols | set(delta) | {t.split(".")[1] for t in pg_cols} | mlflow_metric_names() | PROPOSED
    basenames = tracked_basenames() | {os.path.basename(p) for p in glob.glob(os.path.join(ROOT, "docs", "**", "*"), recursive=True)}
    errors, review = [], []
    for f in files:
        rel = os.path.relpath(f, ROOT)
        for n, line in enumerate(open(f, encoding="utf-8"), 1):
            for tok in re.findall(r"`([^`\n]+)`", line):
                tok = tok.strip()
                first = tok.split()[0] if tok.split() else tok
                # 1) fichiers
                for part in re.findall(r"[\w./\-]+\.(?:py|sh|sql|md|png|txt|tsv|json|ya?ml|patch|toml)\b", tok):
                    if part.startswith(SKIP_PATH) or any(s in tok for s in ("*", "<", "{")):
                        continue
                    if "/" not in part:      # nom seul : doit exister quelque part dans le dépôt
                        if part not in basenames and part.endswith((".py", ".sh", ".sql")):
                            errors.append("%s:%d fichier introuvable : %s" % (rel, n, part))
                        continue
                    if not os.path.exists(os.path.join(ROOT, part)) and not os.path.exists(os.path.join(ROOT, "docs", part)):
                        errors.append("%s:%d fichier introuvable : %s" % (rel, n, part))
                # 2) tables Postgres schema.table et colonnes schema.table.col
                m = re.fullmatch(r"(serving|analytics)\.(\w+)(?:\.(\w+))?", first)
                if m:
                    t = "%s.%s" % (m.group(1), m.group(2))
                    if t not in pg_cols:
                        errors.append("%s:%d table Postgres introuvable : %s" % (rel, n, t))
                    elif m.group(3) and m.group(3) not in pg_cols[t]:
                        errors.append("%s:%d colonne introuvable : %s" % (rel, n, first))
                    continue
                # 3) tables Delta citées seules
                if re.fullmatch(r"(gold_[a-z0-9_]+|ml_training_set|_batch_watermark)", first) and first not in delta and first not in {t.split(".")[1] for t in pg_cols}:
                    errors.append("%s:%d table Delta introuvable : %s" % (rel, n, first))
                # 4) identifiants snake_case inconnus (à revoir à la main)
                if re.fullmatch(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)+", tok) and tok not in known:
                    review.append("%s:%d identifiant absent du code et des schémas : %s" % (rel, n, tok))
    for e in errors:
        print("[ERREUR]", e)
    for r in sorted(set(review)):
        print("[A REVOIR]", r)
    print("[BILAN] %d fichiers contrôlés ; %d erreurs ; %d identifiants à revoir" % (len(files), len(errors), len(set(review))))
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
