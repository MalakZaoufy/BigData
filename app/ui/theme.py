"""Thème sombre : un seul accent (cyan) ; rouge/orange/vert réservés au risque, toujours doublés d'un texte."""
import streamlit as st

COLORS = {
    "bg": "#07090d", "panel": "#10151c", "accent": "#22d3ee", "text": "#e6edf3", "muted": "#8b98a5",
    "ok": "#34d399", "warn": "#fbbf24", "crit": "#f87171",
    "vert": "#34d399", "orange": "#fb923c", "rouge": "#f87171",
}

RISK_STYLE = {
    "Vert": (COLORS["vert"], "● Vert · normal"),
    "Orange": (COLORS["orange"], "▲ Orange · vigilance"),
    "Rouge": (COLORS["rouge"], "■ Rouge · alerte"),
}

_CSS = """
<style>
.block-container {padding-top: 2.2rem; max-width: 1400px;}
[data-testid="stMetric"] {background: #10151c; border: 1px solid #1c2530; border-radius: 14px; padding: 12px 16px;}
.cs-banner {border-radius: 10px; padding: 8px 14px; font-weight: 600; margin-bottom: 14px; border: 1px solid;}
.cs-live {background: #0b2a1f; color: #34d399; border-color: #34d399;}
.cs-snap {background: #2b2208; color: #fbbf24; border-color: #fbbf24;}
.cs-empty {background: #1a1f26; color: #8b98a5; border-color: #3a4552;}
.cs-card {background: #10151c; border: 1px solid #1c2530; border-radius: 14px; padding: 14px 16px;}
.cs-badge {display: inline-block; padding: 2px 10px; border-radius: 999px; font-weight: 700; border: 1px solid;}
@keyframes cs-pulse {0% {box-shadow: 0 0 0 0 rgba(248,113,113,.6);} 70% {box-shadow: 0 0 0 10px rgba(248,113,113,0);} 100% {box-shadow: 0 0 0 0 rgba(248,113,113,0);}}
.cs-rouge {animation: cs-pulse 1.6s infinite;}
@media (prefers-reduced-motion: reduce) {.cs-rouge {animation: none;}}
</style>
"""


def apply_theme() -> None:
    """Injecte le CSS statique (aucune donnée externe)."""
    st.markdown(_CSS, unsafe_allow_html=True)
