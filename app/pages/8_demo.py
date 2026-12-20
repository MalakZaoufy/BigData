"""Page 8 — Démo : simulation d'un pump (actions Docker sécurisées), chronologie injection -> alerte, preuve de réconciliation batch/speed."""
from datetime import timezone
from pathlib import Path

import pandas as pd
import streamlit as st

from app.data import demo_actions, postgres
from app.data.reconciliation import parse_reconciliation_log
from app.data.sources import get_settings
from app.ui import banner
from app.ui.components import limit_note

ROOT = Path(__file__).resolve().parents[2]
RECON_LOG = "docs/verification_logs/verify_lambda_reconciliation.txt"

st.title("🎬 Démo · pump simulé et preuves")
st.caption("Le simulateur réutilise le prix de marché actuel (`scripts/demo_pump_dump.py`). Pour qu'une alerte apparaisse, le speed layer doit tourner.")
settings = get_settings()

st.subheader("1 · Simuler un pump")
if not settings.enable_demo_actions:
    st.info("Actions de démo **désactivées**. Pour les activer : `ENABLE_DEMO_ACTIONS=1` dans l'environnement de l'application (jamais dans le code).")
running = demo_actions.container_running()
if settings.enable_demo_actions and not running:
    st.warning("Le conteneur `cs-binance-ingestor` n'est pas démarré. Démarrez-le vous-même (`docker start cs-binance-ingestor`) : l'application ne le fait pas.")
can = settings.enable_demo_actions and running
symbol = st.selectbox("Symbole (liste fixe)", demo_actions.ALLOWED_SYMBOLS, index=0, disabled=not can)
if st.button("Simuler un pump", key="demo_prepare", disabled=not can):
    st.session_state["demo_token"] = demo_actions.prepare(symbol)
    st.session_state["demo_symbol"] = symbol
token, tsym = st.session_state.get("demo_token"), st.session_state.get("demo_symbol")
if can and token and tsym == symbol:
    st.warning("Confirmation requise : ces commandes seront exécutées (liste blanche, sans shell, %d s de pump simulé, délai max %d s par commande)." % (demo_actions.DEMO_DURATION, demo_actions.CMD_TIMEOUT_S))
    st.code("\n".join(" ".join(c) for c in demo_actions.commands(symbol)), language="bash")
    if st.button("Confirmer et lancer", key="demo_confirm"):
        out = demo_actions.run_demo(symbol, token, settings)
        st.session_state.pop("demo_token", None)
        (st.success if out.started else st.error)(out.message)

st.subheader("2 · Chronologie injection → alerte")


@st.fragment(run_every=5)
def timeline():
    s = demo_actions.state()
    if s["injected_at"] is None:
        st.info("Aucune démo lancée dans cette session de l'application.")
        return
    st.write("Lancement (UTC) : **%s** · symbole **%s** · %s" % (s["injected_at"].strftime("%H:%M:%S"), s["symbol"], "en cours" if s["running"] else "terminé (code %s)" % s["returncode"]))
    res = postgres.fetch_alerts(1, (s["symbol"],), postgres.LEVELS)
    banner.render(res)
    if res.data is None or res.data.empty:
        st.info("Aucune alerte encore enregistrée pour ce symbole.")
        return
    t0 = pd.Timestamp(s["injected_at"]).tz_convert(timezone.utc).tz_localize(None)
    after = res.data[res.data["created_at"] >= t0].sort_values("created_at")
    if after.empty:
        st.info("Pas encore d'alerte après le lancement. Attendu : environ une minute si le speed layer tourne.")
    else:
        a = after.iloc[0]
        st.metric("Délai lancement → première alerte", "%.0f s" % (a["created_at"] - t0).total_seconds())
        st.write("Niveau **%s**, score %.2f. Ce délai inclut la préparation des commandes (quelques secondes)." % (a["risk_level"], a["pump_score"]))


timeline()
limit_note("latency")

st.subheader("3 · Preuve de réconciliation batch / speed")
rec = parse_reconciliation_log(ROOT / RECON_LOG)
if rec is None:
    st.info("Log de vérification introuvable (`%s`) : à confirmer." % RECON_LOG)
else:
    c1, c2 = st.columns(2)
    c1.metric("Fenêtres comparées", rec["n_windows"])
    c2.metric("Écart relatif max (features)", "%.3e" % rec["max_rel_diff"])
    st.caption("Source : `%s`. Preuve limitée à %d fenêtres communes aux deux couches : un échantillon réduit, pas une garantie statistique." % (RECON_LOG, rec["n_windows"]))
    st.dataframe(pd.DataFrame({"feature": list(rec["per_feature"]), "écart relatif max": list(rec["per_feature"].values())}), use_container_width=True, hide_index=True)
