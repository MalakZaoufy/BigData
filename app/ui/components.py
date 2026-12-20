"""Petits composants d'affichage ; tout texte provenant d'une source est échappé."""
import html
import math
from typing import Any

import streamlit as st

from app.data.honesty import LIMITS
from app.ui.theme import RISK_STYLE


def na(value: Any) -> str:
    """Valeur manquante (None/NaN) -> « n/a » ; jamais un 0 trompeur."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "n/a"
    try:
        import pandas as pd
        if pd.isna(value):
            return "n/a"
    except (TypeError, ValueError):
        pass
    return str(value)


def risk_badge(level: str) -> str:
    """Pastille de risque : couleur + icône + texte (jamais la couleur seule)."""
    if level in RISK_STYLE:
        color, label = RISK_STYLE[level]
        return '<span class="cs-badge cs-%s" style="color:%s;border-color:%s">%s</span>' % (level.lower(), color, color, html.escape(label))
    return '<span class="cs-badge" style="color:#8b98a5;border-color:#8b98a5">%s</span>' % html.escape(na(level) if level else "n/a")


def limit_note_html(key: str) -> str:
    lim = LIMITS[key]
    return "<b>%s.</b> %s <i>Source : %s</i>" % (html.escape(lim.label), html.escape(lim.text), html.escape(lim.source))


def limit_note(key: str) -> None:
    """Affiche une limite honnête avec sa source."""
    st.markdown('<div class="cs-card" style="border-left:4px solid #fbbf24">⚠ %s</div>' % limit_note_html(key), unsafe_allow_html=True)


_STATUS_ICON = {"OK": ("#34d399", "✔"), "WARN": ("#fbbf24", "▲"), "CRIT": ("#f87171", "✖"), "NO_DATA": ("#8b98a5", "○")}


def status_label(status: str) -> str:
    """Statut de contrôle : couleur + icône + texte (jamais la couleur seule)."""
    color, icon = _STATUS_ICON.get(status, ("#8b98a5", "?"))
    return '<span class="cs-badge" style="color:%s;border-color:%s">%s %s</span>' % (color, color, icon, html.escape(str(status)))
