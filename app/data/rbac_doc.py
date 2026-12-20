"""Lecture de la matrice RBAC dans docs/governance_rgpd_rbac.md (section 2) : une seule source de vérité, aucune valeur recopiée."""
import re
from pathlib import Path

import pandas as pd


def _clean(cell: str) -> str:
    return re.sub(r"\*\*|`", "", cell).strip()


def parse_rbac_matrix(path: Path) -> pd.DataFrame:
    """Tableau « Matrice RBAC » du document ; DataFrame vide si le fichier ou la section manque."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return pd.DataFrame()
    m = re.search(r"##\s*2\.\s*Matrice RBAC.*?\n(.*?)(?=\n##\s|\Z)", text, flags=re.S)
    if not m:
        return pd.DataFrame()
    lines = [ln for ln in m.group(1).splitlines() if ln.strip().startswith("|")]
    rows = [[_clean(c) for c in ln.strip().strip("|").split("|")] for ln in lines if not re.match(r"^\|\s*:?-{2,}", ln.strip())]
    if len(rows) < 2:
        return pd.DataFrame()
    return pd.DataFrame(rows[1:], columns=rows[0])
