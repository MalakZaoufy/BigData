"""Preuve de réconciliation batch/speed : lecture du log de vérification (docs/verification_logs/verify_lambda_reconciliation.txt)."""
import re
from pathlib import Path
from typing import Optional


def parse_reconciliation_log(path: Path) -> Optional[dict]:
    """{n_windows, max_rel_diff, per_feature} ou None si le log est absent/illisible."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return None
    n = re.search(r"fenêtres comparées\s*:\s*(\d+)", text)
    feats = {m.group(1): float(m.group(2)) for m in re.finditer(r"écart relatif max\s+(\w+)\s*=\s*([0-9.eE+-]+)", text)}
    if not n or not feats:
        return None
    return {"n_windows": int(n.group(1)), "max_rel_diff": max(feats.values()), "per_feature": feats}
