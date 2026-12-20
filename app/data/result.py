"""Résultat uniforme des accès aux données : direct, instantané ou vide. Aucune exception ne remonte à l'interface."""
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Literal, Optional

from app.data import snapshot


@dataclass
class Result:
    data: Any = None
    source: Literal["live", "snapshot", "empty"] = "empty"
    as_of: Optional[datetime] = None
    error: Optional[str] = None
    name: Optional[str] = None  # nom de l'instantané correspondant
    data_ts: Optional[datetime] = None  # horodatage de la donnée la plus récente (≠ as_of : moment de lecture)


def _clean(text: str) -> str:
    """Message d'erreur sur une ligne, sans codes ANSI."""
    return " ".join(re.sub(r"\x1b\[[0-9;]*m", "", text).split())


def _run_with_timeout(fn: Callable[[], Any], timeout_s: float) -> Any:
    """Exécute fn dans un thread démon ; lève TimeoutError au-delà du délai (le thread n'est pas attendu)."""
    box: dict = {}

    def target():
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 - remonté tel quel à l'appelant
            box["error"] = exc

    t = threading.Thread(target=target, daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        raise TimeoutError("délai dépassé (%.1f s)" % timeout_s)
    if "error" in box:
        raise box["error"]
    return box["value"]


def with_fallback(name: str, live: Callable[[], Any], timeout_s: float = 3.0) -> Result:
    """Source réelle (timeout court) -> dernier instantané -> vide. Ne lève jamais."""
    try:
        data = _run_with_timeout(live, timeout_s)
        return Result(data=data, source="live", as_of=datetime.now(timezone.utc), name=name)
    except Exception as exc:  # noqa: BLE001
        err = "%s: %s" % (type(exc).__name__, _clean(str(exc))[:200])
    try:
        loaded = snapshot.load(name)
    except Exception as exc:  # noqa: BLE001
        return Result(error="%s ; instantané illisible (%s)" % (err, type(exc).__name__), name=name)
    if loaded is None:
        return Result(error="%s ; aucun instantané pour « %s »" % (err, name), name=name)
    data, as_of = loaded
    return Result(data=data, source="snapshot", as_of=as_of, error=err, name=name, data_ts=snapshot.load_data_ts(name))
