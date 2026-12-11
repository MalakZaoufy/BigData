"""Exporte les métriques de qualité Great Expectations (M1) vers PostgreSQL (analytics_db.serving).

Permet d'alimenter le KPI « Taux de qualité GX (%) » dans Apache Superset et Grafana
sans modifier le script `src/quality/validate_silver_entry.py` du Membre 1.

Lit les derniers fichiers JSON de validation dans `great_expectations/gx/uncommitted/validations/`
et insère les résultats par suite + un agrégat global (`__ALL__`) dans `serving.gx_quality_metrics`.
"""
import argparse
import json
import os
from datetime import datetime, timezone

DEFAULT_GX_VALIDATIONS_DIRS = [
    "/opt/airflow/great_expectations/gx/uncommitted/validations",
    "/opt/spark-apps/great_expectations/gx/uncommitted/validations",
    "great_expectations/gx/uncommitted/validations",
]

DDL_STATEMENTS = [
    "CREATE SCHEMA IF NOT EXISTS serving",
    """
    CREATE TABLE IF NOT EXISTS serving.gx_quality_metrics (
        run_ts_utc               TIMESTAMP NOT NULL,
        suite_name               TEXT      NOT NULL,
        evaluated_expectations   INT       NOT NULL,
        successful_expectations  INT       NOT NULL,
        unsuccessful_expectations INT      NOT NULL,
        success_percent          DOUBLE PRECISION NOT NULL,
        success                  BOOLEAN   NOT NULL,
        source_file              TEXT      NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS ix_gx_quality_suite_ts ON serving.gx_quality_metrics (suite_name, run_ts_utc DESC)",
    """
    CREATE OR REPLACE VIEW serving.gx_quality_latest AS
    SELECT DISTINCT ON (suite_name)
        run_ts_utc,
        suite_name,
        evaluated_expectations,
        successful_expectations,
        unsuccessful_expectations,
        success_percent,
        success,
        source_file
    FROM serving.gx_quality_metrics
    ORDER BY suite_name, run_ts_utc DESC
    """,
]


def resolve_validations_dir(explicit_dir=None):
    """Retourne le premier répertoire de validations GX existant."""
    if explicit_dir:
        return explicit_dir
    for candidate in DEFAULT_GX_VALIDATIONS_DIRS:
        if os.path.isdir(candidate):
            return candidate
    return DEFAULT_GX_VALIDATIONS_DIRS[0]


def parse_gx_validation_dir(validations_dir):
    """Lit le dernier rapport JSON de chaque suite GX trouvée et ajoute une ligne globale `__ALL__`."""
    if not os.path.isdir(validations_dir):
        return []

    latest_by_suite = {}
    for root, _dirs, files in os.walk(validations_dir):
        for fname in files:
            if not fname.endswith(".json"):
                continue
            fpath = os.path.join(root, fname)
            try:
                with open(fpath, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
            except (OSError, json.JSONDecodeError):
                continue

            meta = data.get("meta") or {}
            stats = data.get("statistics") or {}
            suite_name = meta.get("expectation_suite_name")
            if not suite_name or "evaluated_expectations" not in stats:
                continue

            mtime = os.path.getmtime(fpath)
            prev = latest_by_suite.get(suite_name)
            if prev is not None and prev["_mtime"] >= mtime:
                continue

            evaluated = int(stats.get("evaluated_expectations", 0))
            successful = int(stats.get("successful_expectations", 0))
            unsuccessful = int(stats.get("unsuccessful_expectations", max(evaluated - successful, 0)))
            pct = float(stats.get("success_percent", (100.0 * successful / evaluated) if evaluated else 0.0))
            run_time = meta.get("validation_time")
            run_ts = _parse_gx_time(run_time, fallback_mtime=mtime)

            latest_by_suite[suite_name] = {
                "_mtime": mtime,
                "run_ts_utc": run_ts,
                "suite_name": suite_name,
                "evaluated_expectations": evaluated,
                "successful_expectations": successful,
                "unsuccessful_expectations": unsuccessful,
                "success_percent": round(pct, 2),
                "success": bool(data.get("success", unsuccessful == 0)),
                "source_file": os.path.relpath(fpath, validations_dir),
            }

    if not latest_by_suite:
        return []

    rows = []
    tot_eval = 0
    tot_ok = 0
    all_ok = True
    latest_ts = None
    for suite in sorted(latest_by_suite.keys()):
        item = dict(latest_by_suite[suite])
        item.pop("_mtime", None)
        rows.append(item)
        tot_eval += item["evaluated_expectations"]
        tot_ok += item["successful_expectations"]
        all_ok = all_ok and item["success"]
        if latest_ts is None or item["run_ts_utc"] > latest_ts:
            latest_ts = item["run_ts_utc"]

    overall_pct = round((100.0 * tot_ok / tot_eval) if tot_eval else 0.0, 2)
    rows.append({
        "run_ts_utc": latest_ts or datetime.now(timezone.utc).replace(tzinfo=None),
        "suite_name": "__ALL__",
        "evaluated_expectations": tot_eval,
        "successful_expectations": tot_ok,
        "unsuccessful_expectations": max(tot_eval - tot_ok, 0),
        "success_percent": overall_pct,
        "success": all_ok,
        "source_file": "aggregate(%d suites)" % len(latest_by_suite),
    })
    return rows


def _parse_gx_time(val, fallback_mtime):
    """Parse le format horodaté GX (ex. 20261210T123045.123456Z) en datetime UTC naïf."""
    if isinstance(val, str):
        for fmt in ("%Y%m%dT%H%M%S.%fZ", "%Y%m%dT%H%M%SZ", "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ"):
            try:
                return datetime.strptime(val, fmt)
            except ValueError:
                continue
    return datetime.fromtimestamp(fallback_mtime, tz=timezone.utc).replace(tzinfo=None)


def save_metrics_to_postgres(rows):
    """Crée les objets DDL si nécessaire et insère les métriques GX dans analytics_db."""
    import psycopg2

    conn = psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("ANALYTICS_DB", "analytics_db"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn:
            with conn.cursor() as cur:
                for stmt in DDL_STATEMENTS:
                    cur.execute(stmt)
                for r in rows:
                    cur.execute(
                        """
                        INSERT INTO serving.gx_quality_metrics (
                            run_ts_utc, suite_name, evaluated_expectations,
                            successful_expectations, unsuccessful_expectations,
                            success_percent, success, source_file
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            r["run_ts_utc"],
                            r["suite_name"],
                            r["evaluated_expectations"],
                            r["successful_expectations"],
                            r["unsuccessful_expectations"],
                            r["success_percent"],
                            r["success"],
                            r["source_file"],
                        ),
                    )
    finally:
        conn.close()


def parse_args(argv=None):
    """Analyse les options CLI."""
    ap = argparse.ArgumentParser(description="Exporte les derniers résultats Great Expectations vers Postgres (serving.gx_quality_metrics).")
    ap.add_argument("--gx-dir", default=None, help="dossier uncommitted/validations de Great Expectations")
    ap.add_argument("--dry-run", action="store_true", help="affiche les métriques sans écrire dans Postgres")
    return ap.parse_args(argv)


def main(argv=None):
    """Point d'entrée principal."""
    args = parse_args(argv)
    vdir = resolve_validations_dir(args.gx_dir)
    rows = parse_gx_validation_dir(vdir)

    if not rows:
        print("[GX-EXPORT] Aucun rapport JSON trouvé dans %s (valider Silver avec GX d'abord)." % vdir)
        return

    for r in rows:
        print(
            "[GX-EXPORT] %-25s | %d/%d (%.1f%%) | success=%s"
            % (r["suite_name"], r["successful_expectations"], r["evaluated_expectations"], r["success_percent"], r["success"])
        )

    if not args.dry_run:
        save_metrics_to_postgres(rows)
        print("[GX-EXPORT] %d ligne(s) enregistrée(s) dans analytics_db.serving.gx_quality_metrics." % len(rows))


if __name__ == "__main__":
    main()
