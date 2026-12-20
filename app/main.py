"""Point d'entrée : navigation latérale et thème. Lancer : app/.venv/bin/streamlit run app/main.py"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import streamlit as st

from app.data.sources import load_dotenv
from app.ui.theme import apply_theme

load_dotenv()

st.set_page_config(page_title="CryptoSentinel", page_icon="🛡️", layout="wide")
apply_theme()

PAGES = [
    ("pages/1_vue_ensemble.py", "Vue d'ensemble", "🧭"),
    ("pages/2_marche_direct.py", "Marché en direct", "📈"),
    ("pages/3_alertes.py", "Alertes", "🚨"),
    ("pages/4_analyse_olap.py", "Analyse OLAP", "🧊"),
    ("pages/5_modeles_ml.py", "Modèles ML", "🤖"),
    ("pages/6_surveillance.py", "Surveillance", "🩺"),
    ("pages/7_gouvernance.py", "Gouvernance", "🔐"),
    ("pages/8_demo.py", "Démo", "🎬"),
]
available = [st.Page(p, title=t, icon=i) for p, t, i in PAGES if (Path(__file__).parent / p).exists()]
if available:
    st.navigation(available).run()
else:
    st.title("CryptoSentinel")
    st.info("Aucune page disponible pour l'instant.")
