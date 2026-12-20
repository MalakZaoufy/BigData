"""Cache court pour les accès aux données (TTL en secondes) ; les erreurs ne sont pas conservées plus que le TTL."""
from typing import Callable

import streamlit as st


def cached(fn: Callable, ttl: int) -> Callable:
    """Enveloppe `fn` dans st.cache_data(ttl=ttl). Marché/alertes : 5-10 s ; analytique : 60 s."""
    return st.cache_data(ttl=ttl, show_spinner=False)(fn)
