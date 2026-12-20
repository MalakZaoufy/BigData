"""Lecture/écriture des instantanés (Parquet pour les tables, JSON pour les dictionnaires)."""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Tuple

import pandas as pd

DEFAULT_DIR = Path(__file__).resolve().parents[1] / "snapshots"


def snapshot_dir() -> Path:
    return Path(os.environ.get("SNAPSHOT_DIR", str(DEFAULT_DIR)))


def safe_name(name: str) -> str:
    """Nom de fichier sûr : jamais de séparateur ni de `..` (les noms peuvent venir de valeurs de la base)."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", name).replace("..", "_")


def _meta_path(name: str) -> Path:
    return snapshot_dir() / ("%s.meta.json" % safe_name(name))


def save(name: str, data: Any, as_of: datetime, data_ts: Optional[datetime] = None) -> Path:
    """Écrit l'instantané `name` avec sa date de capture UTC `as_of` et l'horodatage de la donnée la plus récente `data_ts`."""
    d = snapshot_dir()
    d.mkdir(parents=True, exist_ok=True)
    fname = safe_name(name)
    if isinstance(data, pd.DataFrame):
        path, kind = d / ("%s.parquet" % fname), "frame"
        data.to_parquet(path, index=False)
    else:
        path, kind = d / ("%s.json" % fname), "dict"
        path.write_text(json.dumps(data, ensure_ascii=False, default=str), encoding="utf-8")
    _meta_path(name).write_text(json.dumps({"as_of": as_of.astimezone(timezone.utc).isoformat(), "kind": kind,
                                                       "data_ts": data_ts.astimezone(timezone.utc).isoformat() if data_ts else None}), encoding="utf-8")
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
        return pd.read_parquet(d / ("%s.parquet" % safe_name(name))), as_of
    return json.loads((d / ("%s.json" % safe_name(name))).read_text(encoding="utf-8")), as_of


def load_data_ts(name: str) -> Optional[datetime]:
    """Horodatage de la donnée la plus récente de l'instantané (None si inconnu)."""
    mp = _meta_path(name)
    if not mp.exists():
        return None
    v = json.loads(mp.read_text(encoding="utf-8")).get("data_ts")
    return datetime.fromisoformat(v) if v else None
