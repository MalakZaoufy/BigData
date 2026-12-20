"""Page 2 — Marché en direct : 7 actifs, score pump, niveau de risque, volatilité prédite, chandeliers, comparaison."""
import html

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app.data import delta_reader, postgres
from app.data.risk import classify
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import na, risk_badge
from app.ui.theme import COLORS

st.title("📈 Marché en direct")
st.caption("7 actifs Binance · score du modèle anti-pump · volatilité prédite à 5 min. Aucune recommandation d'investissement.")


def fmt_price(x) -> str:
    return "n/a" if pd.isna(x) else "{:.6g}".format(x)


def fmt(x, spec: str) -> str:
    return "n/a" if pd.isna(x) else format(x, spec)


@st.fragment(run_every=10)
def live_section():
    res = cached(postgres.fetch_latest_windows, 5)()
    banner.render(res)
    df = res.data
    if df is None or df.empty:
        st.warning("Aucune fenêtre dans `serving.latest_windows` (le speed layer est arrêté ou la table est vide). Rien à afficher : aucune valeur n'est inventée.")
        return
    last = df.sort_values("window_start").groupby("symbol").tail(1).set_index("symbol")
    cols = st.columns(4)
    for i, sym in enumerate(postgres.SYMBOLS):
        with cols[i % 4]:
            if sym not in last.index:
                st.markdown('<div class="cs-card"><b>%s</b><br>n/a</div>' % html.escape(sym), unsafe_allow_html=True)
                continue
            r = last.loc[sym]
            level = classify(r["pump_score"], r["volume_zscore_30m"], r["buy_pressure_ratio"], r["return_5m"])
            st.markdown('<div class="cs-card"><b>%s</b> · %s<br><span style="font-size:1.6rem">%s</span> USDT<br>%s</div>'
                        % (html.escape(sym), html.escape(na(r["category"])), fmt_price(r["close"]), risk_badge(level or "n/a")), unsafe_allow_html=True)
            st.plotly_chart(charts.gauge(r["pump_score"], "Score pump"), use_container_width=True, key="g_" + sym)
            st.caption("Vol. prédite 5 min : %s · rendement 5 min : %s" % (fmt(r["predicted_vol_5m"], ".5f"), fmt(r["return_5m"], ".2%")))
    st.divider()
    st.subheader("Comparaison des actifs (clôture rebasée à 100)")
    fig = go.Figure()
    for sym, g in df.sort_values("window_start").groupby("symbol"):
        base = g["close"].dropna()
        if base.empty:
            continue
        fig.add_trace(go.Scatter(x=g["window_start"], y=g["close"] / base.iloc[0] * 100, name=sym, mode="lines"))
    fig.update_layout(yaxis_title="Indice (début de fenêtre = 100)")
    st.plotly_chart(charts.style(fig), use_container_width=True, key="cmp")


live_section()

st.subheader("Détail d'un actif · 1 minute")
sym = st.selectbox("Actif", postgres.SYMBOLS, index=postgres.SYMBOLS.index("PEPEUSDT"))
minutes = st.slider("Fenêtre (minutes)", 30, 240, 120, step=10)
ohlc = cached(delta_reader.fetch_ohlc, 10)(sym, minutes)
if ohlc.source != "empty" and ohlc.data is not None and not ohlc.data.empty:
    banner.render(ohlc)
    st.plotly_chart(charts.candles(ohlc.data, "%s · chandeliers 1 min (Delta gold_speed_windows)" % sym), use_container_width=True, key="ohlc")
else:
    fallback = cached(postgres.fetch_candles, 10)(sym, minutes)
    banner.render(fallback)
    if fallback.data is not None and not fallback.data.empty:
        st.caption("Chandeliers indisponibles (MinIO/Delta hors ligne) : courbe de clôture issue de Postgres.")
        f = go.Figure(go.Scatter(x=fallback.data["window_start"], y=fallback.data["close"], mode="lines", line=dict(color=COLORS["accent"]), name="Clôture"))
        f.add_trace(go.Bar(x=fallback.data["window_start"], y=fallback.data["volume"], name="Volume", yaxis="y2", marker_color="#1c3a44", opacity=0.6))
        f.update_layout(yaxis2=dict(overlaying="y", side="right", showgrid=False))
        st.plotly_chart(charts.style(f), use_container_width=True, key="line")
    else:
        st.info("Aucune donnée pour cet actif.")
