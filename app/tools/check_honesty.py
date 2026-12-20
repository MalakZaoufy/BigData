"""Vérification d'honnêteté : chaque nombre affiché par la page Modèles correspond à MLflow, et les chiffres cités dans
docs/m2_metrics_source.md correspondent aux runs. Sortie 0 si tout concorde, 1 sinon.
Usage : app/.venv/bin/python -m app.tools.check_honesty   (MLflow allumé)"""
import sys
from pathlib import Path
from typing import Dict, List, Tuple

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.data import mlflow_client  # noqa: E402
from app.data.honesty import METRIC_DECIMALS  # noqa: E402
from app.data.sources import get_settings, load_dotenv  # noqa: E402

DISPLAY_DECIMALS = METRIC_DECIMALS  # la page affiche les métriques avec ce nombre de décimales
# (préfixe du run_id, métrique, valeur citée dans docs/m2_metrics_source.md §1-§2)
DOC_CLAIMS: List[Tuple[str, str, float]] = [
    ("8ca0d4511a13421491007d261326c70a", "pr_auc", 0.567959),
    ("8ca0d4511a13421491007d261326c70a", "cv_pr_auc", 0.683235),
    ("8ca0d4511a13421491007d261326c70a", "test_real_precision", 0.131148),
    ("8ca0d4511a13421491007d261326c70a", "test_real_recall", 0.888889),
    ("8ca0d4511a13421491007d261326c70a", "test_all_f1", 0.537815),
    ("431651a23deb4a9aa8f935b637c29fae", "pr_auc", 0.492623),
    ("431651a23deb4a9aa8f935b637c29fae", "cv_pr_auc", 0.724908),
    ("856da0a7b9b34dd8a61a18596f123e74", "rmse", 0.000600),
    ("856da0a7b9b34dd8a61a18596f123e74", "naive_persistence_rmse", 0.000637),
    ("856da0a7b9b34dd8a61a18596f123e74", "test_r2", 0.523470),
]


def raw_run_metrics(run_id: str) -> Dict[str, float]:
    """Métriques brutes d'un run, lues directement dans l'API MLflow (indépendamment du code de la page)."""
    r = requests.get(get_settings().mlflow_url + "/api/2.0/mlflow/runs/get", params={"run_id": run_id}, timeout=5)
    r.raise_for_status()
    return {m["key"]: m["value"] for m in r.json()["run"]["data"].get("metrics", [])}


def compare_runs(shown: pd.DataFrame, raw: Dict[str, Dict[str, float]]) -> List[tuple]:
    """Écarts entre les métriques affichées (colonnes m.*, arrondies à 4 décimales) et la source brute."""
    bad = []
    for row in shown.to_dict("records"):
        src = raw.get(row["run_id"], {})
        for col, val in row.items():
            if not col.startswith("m.") or pd.isna(val):
                continue
            name = col[2:]
            expected = src.get(name)
            if expected is None or abs(float(val) - float(expected)) > 0.5 * 10 ** -DISPLAY_DECIMALS:  # demi-unité de la dernière décimale affichée
                bad.append((row["run_id"], name, val, expected))
    return bad


def doc_claim_mismatches(raw: Dict[str, Dict[str, float]], claims=DOC_CLAIMS) -> List[tuple]:
    """Chiffres cités dans la doc qui ne correspondent pas au run (tolérance : 6 décimales)."""
    bad = []
    for rid, metric, claimed in claims:
        got = raw.get(rid, {}).get(metric)
        if got is None or abs(got - claimed) > 5e-7:
            bad.append((rid[:8], metric, claimed, got))
    return bad


def main() -> int:
    load_dotenv()
    exps = mlflow_client.fetch_experiments()
    if exps.source != "live":
        print("MLflow indisponible (%s) : vérification impossible." % exps.error)
        return 2
    raw: Dict[str, Dict[str, float]] = {}
    shown_all = []
    for eid in exps.data["experiment_id"]:
        runs = mlflow_client.fetch_runs(eid)
        if runs.source != "live":
            print("Runs de l'expérience %s indisponibles." % eid)
            return 2
        shown_all.append(runs.data)
        for rid in runs.data["run_id"]:
            raw[rid] = raw_run_metrics(rid)
    shown = pd.concat(shown_all, ignore_index=True)
    n_metrics = int(sum(shown[c].notna().sum() for c in shown.columns if c.startswith("m.")))
    page_bad = compare_runs(shown, raw)
    doc_bad = doc_claim_mismatches(raw)
    print("Page Modèles vs MLflow : %d runs, %d valeurs de métriques comparées, %d écart(s)." % (len(shown), n_metrics, len(page_bad)))
    for b in page_bad:
        print("  ÉCART page  run=%s %s affiché=%s source=%s" % (b[0][:8], b[1], b[2], b[3]))
    print("Doc m2_metrics_source.md vs MLflow : %d chiffres vérifiés, %d écart(s)." % (len(DOC_CLAIMS), len(doc_bad)))
    for b in doc_bad:
        print("  ÉCART doc   run=%s %s cité=%s source=%s" % b)
    ok = not page_bad and not doc_bad
    print("RÉSULTAT : %s" % ("TOUT CONCORDE" if ok else "DIVERGENCES"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
