"""Client REST Marquez (lecture seule) : namespaces, jobs, datasets (avec tags RGPD), lignage."""
from typing import Any, Optional

import pandas as pd
import requests

from app.data.result import Result, with_fallback
from app.data.sources import get_settings

TIMEOUT = 3


def _get(path: str, params: Optional[dict] = None) -> Any:
    r = requests.get(get_settings().marquez_url + path, params=params, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()


def fetch_namespaces() -> Result:
    return with_fallback("marquez_namespaces", lambda: pd.DataFrame([{"name": n["name"]} for n in _get("/api/v1/namespaces").get("namespaces", [])], columns=["name"]))


def fetch_jobs(namespace: str) -> Result:
    def live():
        jobs = _get("/api/v1/namespaces/%s/jobs" % namespace, {"limit": 200}).get("jobs", [])
        return pd.DataFrame([{"name": j["name"], "inputs": len(j.get("inputs", [])), "outputs": len(j.get("outputs", [])),
                              "last_state": (j.get("latestRun") or {}).get("state", "")} for j in jobs], columns=["name", "inputs", "outputs", "last_state"])
    return with_fallback("marquez_jobs_%s" % namespace, live)


def fetch_datasets(namespace: str) -> Result:
    """Datasets avec leurs tags (PII, SENSITIVE, PSEUDONYMIZED, PUBLIC_MARKET, AUDIT_RGPD) en texte « A, B »."""
    def live():
        ds = _get("/api/v1/namespaces/%s/datasets" % namespace, {"limit": 200}).get("datasets", [])
        return pd.DataFrame([{"name": d["name"], "tags": ", ".join(d.get("tags", []))} for d in ds], columns=["name", "tags"])
    return with_fallback("marquez_datasets_%s" % namespace, live)


def fetch_lineage(node_id: str, depth: int = 5) -> Result:
    """Graphe de lignage {nodes: [{id,type,label}], edges: [(source, target)]}."""
    def live():
        graph = _get("/api/v1/lineage", {"nodeId": node_id, "depth": int(depth)}).get("graph", [])
        nodes = [{"id": n["id"], "type": n["type"], "label": n["id"].split(":", 2)[-1]} for n in graph]
        edges = [(n["id"], e["destination"]) for n in graph for e in n.get("outEdges", [])]
        return {"nodes": nodes, "edges": edges}
    return with_fallback("marquez_lineage", live)
