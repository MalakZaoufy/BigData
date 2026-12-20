"""Niveau de risque d'une fenêtre, selon les règles du speed layer (src/lambda/speed_streaming_job.py, lignes 215-220).
Alerte si pump_score >= 0,5 OU règle (z-volume > 3 et achats > 0,7) ; Rouge si pump_score >= 0,7 OU (règle ET return_5m > 0,03) ; sinon Orange ; sinon Vert."""
import math
from typing import Optional

ALERT_THRESHOLD = 0.5
RED_THRESHOLD = 0.7
RULE_Z = 3.0
RULE_BUY = 0.7
RED_RETURN_5M = 0.03


def _nan(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def classify(pump_score, volume_zscore_30m, buy_pressure_ratio, return_5m) -> Optional[str]:
    """Vert / Orange / Rouge ; None si les entrées sont toutes manquantes (jamais un « Vert » trompeur)."""
    if all(_nan(v) for v in (pump_score, volume_zscore_30m, buy_pressure_ratio)):
        return None
    score = 0.0 if _nan(pump_score) else pump_score
    rule = (not _nan(volume_zscore_30m) and volume_zscore_30m > RULE_Z) and (not _nan(buy_pressure_ratio) and buy_pressure_ratio > RULE_BUY)
    if score >= RED_THRESHOLD or (rule and not _nan(return_5m) and return_5m > RED_RETURN_5M):
        return "Rouge"
    if score >= ALERT_THRESHOLD or rule:
        return "Orange"
    return "Vert"
