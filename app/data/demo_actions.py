"""Actions de démonstration Docker — désactivées par défaut (ENABLE_DEMO_ACTIONS=1), confirmation à jeton à usage unique,
symbole pris dans une liste fixe, commandes d'une liste blanche (argv, jamais de shell), délai maximal par commande."""
import secrets
import subprocess
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.data.sources import Settings

ROOT = Path(__file__).resolve().parents[2]
CONTAINER = "cs-binance-ingestor"
ALLOWED_SYMBOLS = ("PEPEUSDT", "DOGEUSDT", "SHIBUSDT")
DEMO_DURATION = 100          # secondes de pump simulé (docs/m2_runbook.md §2)
CMD_TIMEOUT_S = 130
TOKEN_TTL_S = 60
_SCRIPTS = ("simulate_pump_dump.py", "demo_pump_dump.py")

_pending: dict = {}          # jeton -> (symbole, échéance epoch)
_lock = threading.Lock()
_state: dict = {"running": False, "finished": False, "returncode": None, "injected_at": None, "symbol": None, "tail": ""}


@dataclass
class DemoOutcome:
    started: bool
    message: str
    injected_at: Optional[datetime] = None


def prepare(symbol: str) -> str:
    """Étape 1 : réserve un jeton de confirmation valable TOKEN_TTL_S pour ce symbole (liste fixe)."""
    if symbol not in ALLOWED_SYMBOLS:
        raise ValueError("symbole non autorisé")
    token = secrets.token_hex(4)
    with _lock:
        _pending[token] = (symbol, time.time() + TOKEN_TTL_S)
    return token


def commands(symbol: str) -> list:
    """Liste blanche exacte des commandes exécutées pour `symbole` (argv)."""
    cps = [["docker", "cp", str(ROOT / "scripts" / s), "%s:/tmp/%s" % (CONTAINER, s)] for s in _SCRIPTS]
    return cps + [["docker", "exec", CONTAINER, "python", "/tmp/demo_pump_dump.py", "--symbol", symbol, "--duration", str(DEMO_DURATION)]]


def container_running() -> bool:
    """Lecture seule : le conteneur d'ingestion tourne-t-il ? (il doit être démarré par l'utilisateur)."""
    try:
        p = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", CONTAINER], capture_output=True, text=True, timeout=5)
        return p.returncode == 0 and p.stdout.strip() == "true"
    except (OSError, subprocess.SubprocessError):
        return False


def state() -> dict:
    with _lock:
        return dict(_state)


def _execute(symbol: str) -> None:
    rc, tail = 0, ""
    try:
        for argv in commands(symbol):
            p = subprocess.run(argv, capture_output=True, text=True, timeout=CMD_TIMEOUT_S, shell=False)
            tail = ((p.stdout or "") + (p.stderr or ""))[-500:]
            rc = p.returncode
            if rc != 0:
                break
    except (OSError, subprocess.SubprocessError) as exc:
        rc, tail = -1, "%s" % type(exc).__name__
    with _lock:
        _state.update(running=False, finished=True, returncode=rc, tail=tail)


def run_demo(symbol: str, confirm_token: str, settings: Settings, background: bool = True) -> DemoOutcome:
    """Étape 2 : lance la démo si l'option est active et le jeton valide (usage unique, lié au symbole, non expiré)."""
    if not settings.enable_demo_actions:
        return DemoOutcome(False, "Actions de démo désactivées : définir ENABLE_DEMO_ACTIONS=1 dans l'environnement.")
    if symbol not in ALLOWED_SYMBOLS:
        return DemoOutcome(False, "Symbole non autorisé.")
    with _lock:
        entry = _pending.pop(confirm_token, None) if confirm_token else None
        if entry is None or entry[0] != symbol or entry[1] < time.time():
            return DemoOutcome(False, "Confirmation absente, expirée ou déjà utilisée.")
        if _state["running"]:
            return DemoOutcome(False, "Une démo est déjà en cours.")
        now = datetime.now(timezone.utc)
        _state.update(running=True, finished=False, returncode=None, injected_at=now, symbol=symbol, tail="")
    if background:
        threading.Thread(target=_execute, args=(symbol,), daemon=True).start()
    else:
        _execute(symbol)
    return DemoOutcome(True, "Démo lancée pour %s." % symbol, now)
