"""Page 6 — Surveillance : contrôles par statut, PSI par feature, historique, fraîcheur, retard batch, âge du modèle."""
import html

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app.data import postgres
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import limit_note, na, status_label
from app.ui.theme import COLORS

ORDER = ["CRIT", "WARN", "NO_DATA", "OK"]

st.title("🩺 Surveillance")
st.caption("Contrôles du pipeline mesurés par `monitor_pipeline.py` et enregistrés dans `serving.monitoring_latest`.")

res = cached(postgres.fetch_monitoring_latest, 30)()
banner.render(res)
df = res.data
if df is None or df.empty:
    st.info("Aucun contrôle disponible. Aucune valeur n'est inventée.")
    st.stop()

counts = df["status"].value_counts()
cols = st.columns(4)
for c, s in zip(cols, ORDER, strict=True):
    c.metric(s, int(counts.get(s, 0)))
    c.markdown(status_label(s), unsafe_allow_html=True)
st.caption("%d contrôles au dernier relevé." % len(df))

st.subheader("Contrôles par statut")
for s in ORDER:
    sub = df[df["status"] == s]
    if sub.empty:
        continue
    with st.expander("%s · %d contrôle(s)" % (s, len(sub)), expanded=s in ("CRIT", "WARN")):
        gcols = st.columns(3)
        for i, r in enumerate(sub.itertuples()):
            with gcols[i % 3]:
                st.markdown('<div class="cs-card">%s<br><b>%s</b> %s<br>valeur : %s<br><small>%s</small></div>'
                            % (status_label(r.status), html.escape(r.check_name), html.escape(r.scope or ""), na(None if pd.isna(r.value) else round(r.value, 3)), html.escape(str(r.detail or ""))),
                            unsafe_allow_html=True)

st.subheader("Dérive des features (PSI)")
psi = df[df["check_name"] == "feature_psi"].sort_values("value", ascending=False)
if not psi.empty:
    fig = charts.bar_status(psi.assign(value=psi["value"].fillna(0)), "scope", "value", "status")
    warn, crit = psi["warn_threshold"].dropna(), psi["crit_threshold"].dropna()
    if not warn.empty:
        fig.add_hline(y=float(warn.iloc[0]), line_dash="dot", line_color=COLORS["warn"], annotation_text="seuil WARN %g" % warn.iloc[0])
    if not crit.empty:
        fig.add_hline(y=float(crit.iloc[0]), line_dash="dot", line_color=COLORS["crit"], annotation_text="seuil CRIT %g" % crit.iloc[0])
    st.plotly_chart(fig, use_container_width=True, key="psi")
    st.caption("NO_DATA (barre grise, valeur 0 affichée) = pas assez de fenêtres récentes pour évaluer : ce n'est pas « stable ».")
limit_note("psi_drift")

st.subheader("Fraîcheur, retard batch, âge du modèle")
k1, k2, k3 = st.columns(3)
fr = df[df["check_name"] == "data_freshness_min"]
bl = df[df["check_name"] == "batch_watermark_lag_h"]
ma = df[df["check_name"] == "model_production_age_days"]
k1.metric("Fraîcheur max (min)", na(None if fr.empty else round(fr["value"].max(), 1)))
k2.metric("Retard batch (h)", na(None if bl.empty else round(bl["value"].iloc[0], 1)))
k3.metric("Âge du modèle le plus ancien (jours)", na(None if ma.empty else round(ma["value"].max(), 1)))

st.subheader("Historique")
checks = df[["check_name", "scope"]].drop_duplicates()
labels = ["%s | %s" % (r.check_name, r.scope) if r.scope else r.check_name for r in checks.itertuples()]
pick = st.selectbox("Contrôle", labels, index=labels.index("alert_delay_p95_s") if "alert_delay_p95_s" in labels else 0)
name, _, scope = pick.partition(" | ")
hist = cached(postgres.fetch_monitoring_history, 60)(name, scope, 30)
banner.render(hist)
if hist.data is not None and not hist.data.empty:
    fig2 = go.Figure(go.Scatter(x=hist.data["ts"], y=hist.data["value"], mode="lines+markers", line=dict(color=COLORS["accent"]),
                                text=hist.data["status"], hovertemplate="%{x}<br>%{y}<br>statut %{text}"))
    st.plotly_chart(charts.style(fig2), use_container_width=True, key="hist")
