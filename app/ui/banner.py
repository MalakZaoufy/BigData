"""Bandeau d'état de la source : vert « EN DIRECT » ou ambre « DONNÉES DU … ». Un instantané n'est jamais présenté comme du direct."""
import html
from datetime import datetime
from typing import Optional

import streamlit as st

from app.data.result import Result

STALE_AFTER_S = 15 * 60


def banner_html(result: Result, now: Optional[datetime] = None) -> str:
    """HTML du bandeau, construit uniquement à partir de valeurs internes (erreur échappée)."""
    if result.source == "live" and result.as_of:
        stale = ""
        if result.data_ts is not None and (result.as_of - result.data_ts).total_seconds() > STALE_AFTER_S:
            stale = ' · <span style="color:#fbbf24">⚠ dernière donnée du %s UTC (ancienne)</span>' % result.data_ts.strftime("%Y-%m-%d %H:%M")
        return '<div class="cs-banner cs-live">● EN DIRECT · mis à jour à %s%s</div>' % (result.as_of.strftime("%H:%M:%S"), stale)
    if result.source == "snapshot" and result.as_of:
        age = " · dernière donnée du %s UTC" % result.data_ts.strftime("%Y-%m-%d %H:%M") if result.data_ts else ""
        return '<div class="cs-banner cs-snap">◐ DONNÉES DU %s UTC (source hors ligne)%s</div>' % (result.as_of.strftime("%Y-%m-%d %H:%M"), age)
    err = html.escape(result.error or "source indisponible")
    return '<div class="cs-banner cs-empty">○ AUCUNE DONNÉE · %s</div>' % err


def render(result: Result) -> None:
    st.markdown(banner_html(result), unsafe_allow_html=True)
