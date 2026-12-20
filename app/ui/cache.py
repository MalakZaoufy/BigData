"""Cache court pour les accès aux données (TTL en secondes) ; les erreurs ne sont pas conservées plus que le TTL."""
from typing import Callable

import streamlit as st

MAX_ENTRIES = 64  # borne mémoire : une entrée par jeu d'arguments (symbole, filtres…)


def cached(fn: Callable, ttl: int) -> Callable:
    """Enveloppe `fn` dans st.cache_data(ttl=ttl). Marché/alertes : 5-10 s ; analytique : 60 s."""
    return st.cache_data(ttl=ttl, max_entries=MAX_ENTRIES, show_spinner=False)(fn)
