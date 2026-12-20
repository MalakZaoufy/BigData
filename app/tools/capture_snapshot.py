"""Capture des sources réelles en instantanés (app/snapshots/*.parquet|json) avec as_of UTC.
Refuse toute écriture contenant une colonne PII, un motif de secret ou une valeur secrète du .env.
Usage : app/.venv/bin/python -m app.tools.capture_snapshot   (stack allumée, .env présent)"""
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, List, Optional

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.data import snapshot  # noqa: E402
from app.data.sources import load_dotenv  # noqa: E402

MAX_ROWS = 5000
PII_COLUMNS = {"full_name", "email", "ip_address"}
SECRET_COLUMN_RE = re.compile(r"(pass(word)?|secret|token|api_?key|access_?key|private_?key)", re.I)
SECRET_VALUE_RES = [re.compile(p) for p in (r"AKIA[0-9A-Z]{16}", r"-----BEGIN [A-Z ]*PRIVATE KEY-----", r"(?i)(password|passwd|secret)\s*[=:]\s*\S{3,}")]
SECRET_KEY_RE = re.compile(r"(PASSWORD|SECRET|KEY|SALT|TOKEN)", re.I)


class SnapshotRefused(Exception):
    """Instantané refusé : PII ou secret détecté (le contenu n'est jamais affiché)."""


def env_secret_values(env_path: Path = ROOT / ".env") -> List[str]:
    """Valeurs (>= 6 caractères) des variables d'allure secrète du .env et de l'environnement."""
    vals = set()
    pairs = []
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.split("=", 1)
                pairs.append((k.strip(), v.strip().strip('"').strip("'")))
    pairs += list(os.environ.items())
    for k, v in pairs:
        if SECRET_KEY_RE.search(k) and len(v) >= 6:
            vals.add(v)
    return sorted(vals)


def _bad_column(c: str) -> bool:
    lc = str(c).lower()
    return lc in PII_COLUMNS or lc.startswith("wallet_") or bool(SECRET_COLUMN_RE.search(lc))


def _scan_text(text: str, forbidden: Iterable[str]) -> None:
    if any(v and v in text for v in forbidden) or any(r.search(text) for r in SECRET_VALUE_RES):
        raise SnapshotRefused("secret détecté dans les données")


def assert_clean(data, forbidden: Iterable[str]) -> None:
    """Lève SnapshotRefused si `data` (DataFrame ou dict) contient une colonne PII/secret, un motif de secret ou une valeur du .env."""
    forbidden = list(forbidden)
    if isinstance(data, pd.DataFrame):
        bad = [c for c in data.columns if _bad_column(c)]
        if bad:
            raise SnapshotRefused("colonne interdite : %s" % ", ".join(map(str, bad)))
        for c in data.columns:
            if pd.api.types.is_string_dtype(data[c]) or pd.api.types.is_object_dtype(data[c]):  # pandas 3 : dtype « str », plus « object »
                col = data[c].dropna().astype(str)
                if col.empty:
                    continue
                joined = "\n".join(col.unique())
                _scan_text(joined, forbidden)
    else:
        _scan_text(json.dumps(data, default=str, ensure_ascii=False), forbidden)


def default_targets() -> List[Callable]:
    """Fonctions fetch_* à capturer, dans l'ordre. Les paramètres dépendants (alertes -> features) sont ajoutés à l'exécution."""
    from app.data import delta_reader, kafka_probe, marquez_client, mlflow_client, postgres
    t: List[Callable] = [marquez_client.fetch_namespaces, lambda: marquez_client.fetch_jobs("cryptosentinel"), lambda: marquez_client.fetch_datasets("cryptosentinel"),
                         lambda: marquez_client.fetch_lineage("dataset:cryptosentinel:analytics_db.analytics.gold_fact_market_windows", 5),
                         postgres.fetch_latest_windows, lambda: postgres.fetch_alerts(720), postgres.fetch_alert_delay, postgres.fetch_monitoring_latest, postgres.fetch_gx_quality,
                         lambda: postgres.fetch_olap_cube(True), lambda: postgres.fetch_olap_cube(False), lambda: postgres.fetch_olap_rollup(True), lambda: postgres.fetch_olap_rollup(False),
                         lambda: postgres.fetch_olap_rank(True), lambda: postgres.fetch_olap_rank(False), postgres.fetch_olap_layers,
                         delta_reader.fetch_layer_volumes, delta_reader.fetch_watermark, kafka_probe.fetch_offsets, mlflow_client.fetch_experiments, mlflow_client.fetch_registry]
    for s in postgres.SYMBOLS:
        t += [lambda s=s: postgres.fetch_candles(s, 240), lambda s=s: delta_reader.fetch_ohlc(s, 240)]
    for chk, scope in (("alert_delay_p95_s", ""), ("max_feature_psi", ""), ("batch_watermark_lag_h", "")):
        t.append(lambda c=chk, sc=scope: postgres.fetch_monitoring_history(c, sc, 30))
    return t


def dependent_targets(done: dict) -> List[Callable]:
    """Cibles qui dépendent de résultats déjà capturés : features des fenêtres d'alerte, runs et importances MLflow."""
    from app.data import mlflow_client, postgres
    t: List[Callable] = []
    alerts = done.get("alerts")
    if isinstance(alerts, pd.DataFrame):
        for r in alerts.drop_duplicates(["symbol", "window_start"]).itertuples():
            t.append(lambda r=r: postgres.fetch_window_features(r.symbol, r.window_start))
    exps = done.get("mlflow_experiments")
    if isinstance(exps, pd.DataFrame):
        for eid in exps["experiment_id"]:
            t.append(lambda e=eid: mlflow_client.fetch_runs(e))
    reg = done.get("mlflow_registry")
    if isinstance(reg, pd.DataFrame):
        for rid in reg.loc[reg["stage"] == "Production", "run_id"]:
            t.append(lambda r=rid: mlflow_client.fetch_feature_importance(r))
    return t


def capture_all(out_dir: Path, targets: Optional[List[Callable]] = None, forbidden: Optional[List[str]] = None, max_rows: int = MAX_ROWS) -> dict:
    """Capture chaque cible « live » après contrôle ; retourne {nom: nombre de lignes}. Les résultats non live ne sont jamais écrits."""
    os.environ["SNAPSHOT_DIR"] = str(out_dir)
    forbidden = env_secret_values() if forbidden is None else forbidden
    report: dict = {}
    done: dict = {}

    def run(fn: Callable) -> None:
        r = fn()
        if r.source != "live" or r.data is None or not r.name:
            print("  ignoré  %-45s (%s)" % (r.name or "?", r.source))
            return
        if isinstance(r.data, pd.DataFrame) and r.data.empty:
            print("  ignoré  %-45s (vide : l'instantané existant est conservé)" % r.name)
            return
        data = r.data.head(max_rows) if isinstance(r.data, pd.DataFrame) else r.data
        assert_clean(data, forbidden)
        snapshot.save(r.name, data, r.as_of or datetime.now(timezone.utc), data_ts=r.data_ts)
        report[r.name] = len(data) if isinstance(data, pd.DataFrame) else 1
        done[r.name] = data
        print("  capturé %-45s %s" % (r.name, report[r.name]))

    for fn in (targets if targets is not None else default_targets()):
        run(fn)
    if targets is None:
        for fn in dependent_targets(done):
            run(fn)
    return report


def main() -> int:
    load_dotenv()
    out = snapshot.snapshot_dir()
    print("Capture vers %s" % out)
    try:
        report = capture_all(out)
    except SnapshotRefused as exc:
        print("REFUSÉ : %s" % exc)
        return 1
    print("%d instantanés écrits, %d lignes au total." % (len(report), sum(report.values())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
