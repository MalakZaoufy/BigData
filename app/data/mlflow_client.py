"""Client REST MLflow (lecture seule). Les noms d'expériences et de modèles sont découverts par l'API, jamais devinés."""
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
import requests

from app.data.result import Result, with_fallback
from app.data.sources import get_settings

PROJECT_PREFIX = "cryptosentinel-"
TIMEOUT = 3


def _post(path: str, body: dict) -> Any:
    r = requests.post(get_settings().mlflow_url + path, json=body, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()


def _get(path: str, params: Optional[dict] = None) -> Any:
    r = requests.get(get_settings().mlflow_url + path, params=params, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()


def _ms(v) -> Optional[datetime]:
    return datetime.fromtimestamp(int(v) / 1000, tz=timezone.utc) if v else None


def fetch_experiments() -> Result:
    def live():
        exps = _post("/api/2.0/mlflow/experiments/search", {"max_results": 100}).get("experiments", [])
        return pd.DataFrame([{"experiment_id": e["experiment_id"], "name": e["name"]} for e in exps if e["name"].startswith(PROJECT_PREFIX)],
                            columns=["experiment_id", "name"])
    return with_fallback("mlflow_experiments", live)


def fetch_runs(experiment_id: str) -> Result:
    """Runs d'une expérience : une ligne par run, métriques `m.<nom>` et paramètres `p.<nom>`."""
    def live():
        runs = _post("/api/2.0/mlflow/runs/search", {"experiment_ids": [str(experiment_id)], "max_results": 200, "order_by": ["attributes.start_time DESC"]}).get("runs", [])
        rows = []
        for r in runs:
            tags = {t["key"]: t["value"] for t in r["data"].get("tags", [])}
            row = {"run_id": r["info"]["run_id"], "status": r["info"]["status"], "start_time": _ms(r["info"].get("start_time")), "run_name": tags.get("mlflow.runName", "")}
            row.update({"m." + m["key"]: m["value"] for m in r["data"].get("metrics", [])})
            row.update({"p." + p["key"]: p["value"] for p in r["data"].get("params", [])})
            rows.append(row)
        return pd.DataFrame(rows)
    r = with_fallback("mlflow_runs_%s" % experiment_id, live)
    if isinstance(r.data, pd.DataFrame) and "start_time" in r.data and not r.data.empty:
        r.data_ts = pd.to_datetime(r.data["start_time"], utc=True).max().to_pydatetime()
    return r


def fetch_registry() -> Result:
    """Versions de tous les modèles enregistrés avec leur stage (Production/Staging/None)."""
    def live():
        models = _get("/api/2.0/mlflow/registered-models/search", {"max_results": 100}).get("registered_models", [])
        rows = []
        for m in models:
            for v in _get("/api/2.0/mlflow/model-versions/search", {"filter": "name='%s'" % m["name"].replace("'", "")}).get("model_versions", []):
                rows.append({"model": v["name"], "version": v["version"], "stage": v.get("current_stage", "None"), "run_id": v.get("run_id", ""), "created": _ms(v.get("creation_timestamp"))})
        return pd.DataFrame(rows, columns=["model", "version", "stage", "run_id", "created"])
    return with_fallback("mlflow_registry", live)


def fetch_feature_importance(run_id: str) -> Result:
    """feature_importances.json du run (artefact), sinon vide."""
    def live():
        r = requests.get(get_settings().mlflow_url + "/get-artifact", params={"run_id": run_id, "path": "feature_importances.json"}, timeout=TIMEOUT)
        r.raise_for_status()
        d = r.json()
        return pd.DataFrame({"feature": list(d), "importance": [float(v) for v in d.values()]}).sort_values("importance", ascending=False)
    return with_fallback("mlflow_importance_%s" % run_id[:8], live)
