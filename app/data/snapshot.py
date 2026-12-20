"""Lecture/écriture des instantanés (Parquet pour les tables, JSON pour les dictionnaires)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Tuple

import pandas as pd

DEFAULT_DIR = Path(__file__).resolve().parents[1] / "snapshots"


def snapshot_dir() -> Path:
    return Path(os.environ.get("SNAPSHOT_DIR", str(DEFAULT_DIR)))


def _meta_path(name: str) -> Path:
    return snapshot_dir() / ("%s.meta.json" % name)


def save(name: str, data: Any, as_of: datetime) -> Path:
    """Écrit l'instantané `name` avec sa date UTC `as_of`."""
    d = snapshot_dir()
    d.mkdir(parents=True, exist_ok=True)
    if isinstance(data, pd.DataFrame):
        path, kind = d / ("%s.parquet" % name), "frame"
        data.to_parquet(path, index=False)
    else:
        path, kind = d / ("%s.json" % name), "dict"
        path.write_text(json.dumps(data, ensure_ascii=False, default=str), encoding="utf-8")
    _meta_path(name).write_text(json.dumps({"as_of": as_of.astimezone(timezone.utc).isoformat(), "kind": kind}), encoding="utf-8")
    return path


def load(name: str) -> Optional[Tuple[Any, datetime]]:
    """Retourne (données, as_of UTC) ou None si l'instantané n'existe pas."""
    mp = _meta_path(name)
    if not mp.exists():
        return None
    meta = json.loads(mp.read_text(encoding="utf-8"))
    as_of = datetime.fromisoformat(meta["as_of"])
    d = snapshot_dir()
    if meta["kind"] == "frame":
        return pd.read_parquet(d / ("%s.parquet" % name)), as_of
    return json.loads((d / ("%s.json" % name)).read_text(encoding="utf-8")), as_of
