"""Limites connues du projet, affichées dans l'UI. Chaque chiffre est cité avec sa source (docs/m2_metrics_source.md).
`numbers` liste les chaînes exactes qui doivent figurer dans ce document (vérifié par les tests)."""
from dataclasses import dataclass
from typing import Tuple

SRC = "docs/m2_metrics_source.md"
METRIC_DECIMALS = 6  # décimales affichées pour les métriques MLflow (comme docs/m2_metrics_source.md)


@dataclass(frozen=True)
class Limit:
    label: str
    text: str
    source: str
    numbers: Tuple[str, ...] = ()


LIMITS = {
    "pump_precision_real": Limit(
        "Précision du détecteur de pump sur cas réels",
        "Sur les cas réels du test, la précision est d'environ 0,13 (rappel 0,89) : 9 positifs réels, 8 trouvés, 53 fausses alertes. "
        "Avec 9 positifs seulement, l'estimation est très fragile.",
        SRC + " §1", ("0,131148", "0,888889", "9 positifs réels", "53 fausses alertes")),
    "synthetic_share": Limit(
        "Épisodes simulés dans l'entraînement",
        "84,1 % des positifs d'entraînement sont synthétiques (160 épisodes générés). La PR-AUC « tous » est portée en grande partie par eux.",
        SRC + " §1", ("84,1 %", "160 générés")),
    "latency": Limit(
        "Latence de l'alerte Rouge",
        "31 à 63 s mesurées (4 mesures) pour une cible de 30 s : la cible n'est pas atteinte.",
        SRC + " §6", ("31 à 63 s", "cible de 30 s n'est pas atteinte")),
    "psi_drift": Limit(
        "Dérive des features (PSI)",
        "PSI maximal observé le 2026-12-06 : 2,70 (realized_vol_15m). Cause non établie : régime de marché ou écart entre bougies d'entraînement et barres construites depuis les trades.",
        SRC + " §7 ; docs/m2_surveillance.md", ("2,70",)),
    "batch_lag": Limit(
        "Retard du batch",
        "Le retard réel se lit sur le watermark en direct. Relevé du 2026-12-06 : 80,5 h (watermark 2026-12-03 14:58).",
        SRC + " §7", ("80,5 h", "2026-12-03 14:58")),
    "oos_scoring": Limit(
        "Scores hors échantillon",
        "Les scores d'avant la coupure train/test (2026-10-13) sont dans l'échantillon d'entraînement : seul `scored_out_of_sample` désigne les fenêtres évaluées honnêtement.",
        SRC + " §1 ; docs/m2_status.md §4", ("2026-10-13",)),
}
