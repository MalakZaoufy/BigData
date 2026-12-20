"""Page 3 — Alertes : flux filtrable, détail (règle vs modèle), chronologie, délai de détection (alertes live uniquement)."""
import html

import pandas as pd
import plotly.express as px
import streamlit as st

from app.data import postgres, risk
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import limit_note, na, risk_badge
from app.ui.theme import COLORS

st.title("🚨 Alertes")
st.caption("Une alerte se déclenche si le modèle donne pump_score ≥ %.1f, ou si la règle métier est vraie (z-volume > %g et achats > %.1f). Rouge si score ≥ %.1f, ou règle et rendement 5 min > %.2f."
           % (risk.ALERT_THRESHOLD, risk.RULE_Z, risk.RULE_BUY, risk.RED_THRESHOLD, risk.RED_RETURN_5M))

c1, c2, c3 = st.columns([2, 2, 1])
symbols = c1.multiselect("Symboles", postgres.SYMBOLS, default=list(postgres.SYMBOLS))
levels = c2.multiselect("Niveaux", ["Orange", "Rouge"], default=["Orange", "Rouge"])
hours = c3.number_input("Heures", min_value=1, max_value=720, value=24, step=1)


@st.fragment(run_every=10)
def alerts_section():
    res = cached(postgres.fetch_alerts, 5)(int(hours), tuple(symbols) or postgres.SYMBOLS, tuple(levels) or postgres.LEVELS)
    banner.render(res)
    df = res.data
    if df is None:
        st.info("Source indisponible : aucune alerte à afficher.")
        return
    if df.empty:
        st.info("Aucune alerte pour ces filtres. Aucune valeur n'est inventée.")
        return
    m1, m2, m3 = st.columns(3)
    m1.metric("Alertes", len(df))
    m2.metric("Rouges", int((df["risk_level"] == "Rouge").sum()))
    m3.metric("Orange", int((df["risk_level"] == "Orange").sum()))
    st.caption("La fenêtre d'heures se compte avant la dernière alerte de la table (la table peut être ancienne : voir le bandeau).")
    fig = px.scatter(df, x="created_at", y="symbol", color="risk_level", hover_data=["reason", "pump_score"],
                     color_discrete_map={"Rouge": COLORS["rouge"], "Orange": COLORS["orange"], "Vert": COLORS["vert"]}, symbol="risk_level", title="Chronologie des alertes (forme + couleur = niveau)")
    fig.update_traces(marker=dict(size=14))
    st.plotly_chart(charts.style(fig), width="stretch", key="timeline")
    st.dataframe(df[["created_at", "symbol", "risk_level", "pump_score", "predicted_vol_5m", "reason"]], width="stretch", hide_index=True)

    st.subheader("Détail d'une alerte")
    ids = list(df["alert_id"])
    labels = {r.alert_id: "%s · %s · %s" % (r.created_at, r.symbol, r.risk_level) for r in df.itertuples()}
    pick = st.selectbox("Alerte", ids, format_func=lambda a: labels[a])
    a = df[df["alert_id"] == pick].iloc[0]
    st.markdown("%s &nbsp; **%s** · fenêtre %s" % (risk_badge(a["risk_level"]), html.escape(str(a["symbol"])), a["window_start"]), unsafe_allow_html=True)
    st.text("Raison : %s" % a["reason"])
    feat = cached(postgres.fetch_window_features, 60)(a["symbol"], a["window_start"])
    if feat.data is not None and not feat.data.empty:
        f = feat.data.iloc[0]
        model_hit = f["pump_score"] >= risk.ALERT_THRESHOLD
        rule = f["volume_zscore_30m"] > risk.RULE_Z and f["buy_pressure_ratio"] > risk.RULE_BUY
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("pump_score", na(round(f["pump_score"], 3)) if pd.notna(f["pump_score"]) else "n/a")
        k2.metric("z-volume 30 min", na(round(f["volume_zscore_30m"], 2)) if pd.notna(f["volume_zscore_30m"]) else "n/a")
        k3.metric("Achats", "%.0f %%" % (f["buy_pressure_ratio"] * 100) if pd.notna(f["buy_pressure_ratio"]) else "n/a")
        k4.metric("Rendement 5 min", "%.2f %%" % (f["return_5m"] * 100) if pd.notna(f["return_5m"]) else "n/a")
        yes = {True: "oui", False: "non"}
        st.write("Modèle (score ≥ %.1f) : **%s** · Règle (z > %g et achats > %.1f) : **%s**" % (risk.ALERT_THRESHOLD, yes[bool(model_hit)], risk.RULE_Z, risk.RULE_BUY, yes[bool(rule)]))
    else:
        st.caption("Features de cette fenêtre indisponibles : `serving.latest_windows` ne garde que les dernières 120 minutes.")


alerts_section()

st.subheader("Délai de détection")
d = cached(postgres.fetch_alert_delay, 10)()
banner.render(d)
if d.data is not None and not d.data.empty:
    r = d.data.iloc[0]
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Alertes live (≤ 300 s)", int(r["live_n"]))
    k2.metric("Alertes rejouées (exclues)", int(r["replayed_n"]))
    k3.metric("Délai médian", "%.0f s" % r["p50_s"] if pd.notna(r["p50_s"]) else "n/a")
    k4.metric("Délai p95", "%.0f s" % r["p95_s"] if pd.notna(r["p95_s"]) else "n/a")
    st.caption("Le délai inclut jusqu'à 60 s de durée de la minute elle-même. Les alertes rejouées au démarrage du speed layer (délai > 300 s) sont exclues (docs/m2_surveillance.md).")
limit_note("latency")
