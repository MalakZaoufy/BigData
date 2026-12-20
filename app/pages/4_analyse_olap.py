"""Page 4 — Analyse OLAP : cube, rollup, classement, comparaison batch/speed, répartition des alertes (SQL Postgres sur analytics.*)."""
import plotly.express as px
import streamlit as st

from app.data import postgres
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import limit_note
from app.ui.theme import COLORS

st.title("🧊 Analyse OLAP · schéma en étoile Gold")
oos = st.toggle("Fenêtres hors échantillon seulement (`scored_out_of_sample`)", value=True)
if oos:
    st.subheader("Résultats hors échantillon : fenêtres évaluées après la coupure train/test")
else:
    st.subheader("Toutes les fenêtres, y compris celles vues à l'entraînement")
    st.warning("Les scores d'avant la coupure train/test sont dans l'échantillon d'entraînement : ils flattent le modèle.")
limit_note("oos_scoring")

tab_cube, tab_roll, tab_rank, tab_layers, tab_alerts = st.tabs(["Cube", "Rollup", "Classement (RANK)", "Batch vs speed", "Répartition des alertes"])

with tab_cube:
    cube = cached(postgres.fetch_olap_cube, 60)(oos)
    banner.render(cube)
    if cube.data is not None and not cube.data.empty:
        d = cube.data
        detail = d[(d["g1"] == 0) & (d["g2"] == 0) & (d["g3"] == 0)]
        c1, c2 = st.columns(2)
        cats = c1.multiselect("Catégorie", sorted(detail["categorie"].unique()), default=sorted(detail["categorie"].unique()))
        sess = c2.multiselect("Session", sorted(detail["session"].unique()), default=sorted(detail["session"].unique()))
        f = detail[detail["categorie"].isin(cats) & detail["session"].isin(sess)]
        if f.empty:
            st.info("Aucune ligne pour ces filtres.")
        else:
            pv = f.pivot_table(index=["categorie", "session"], columns="niveau_risque", values="fenetres", aggfunc="sum", fill_value=0)
            st.plotly_chart(charts.style(px.imshow(pv, aspect="auto", color_continuous_scale="Teal", labels=dict(color="fenêtres"), title="Fenêtres par catégorie × session (lignes) et niveau de risque (colonnes)"), 420), use_container_width=True, key="heat")
        st.caption("Lignes « TOUS » = sous-totaux et total du CUBE (GROUPING = 1).")
        st.dataframe(d.drop(columns=["g1", "g2", "g3"]), use_container_width=True, hide_index=True)

with tab_roll:
    roll = cached(postgres.fetch_olap_rollup, 60)(oos)
    banner.render(roll)
    if roll.data is not None and not roll.data.empty:
        r = roll.data
        sub = r[(r["g1"] == 0) & (r["g2"] == 1)]
        st.plotly_chart(charts.style(px.bar(sub, x="categorie", y="volume_usdt", color_discrete_sequence=[COLORS["accent"]], title="Volume (USDT) par catégorie")), use_container_width=True, key="roll")
        st.dataframe(r.drop(columns=["g1", "g2"]), use_container_width=True, hide_index=True)

with tab_rank:
    rank = cached(postgres.fetch_olap_rank, 60)(oos, 10)
    banner.render(rank)
    if rank.data is not None and not rank.data.empty:
        k = rank.data.assign(libelle=lambda x: x["symbol"] + " · " + x["market_session"])
        st.plotly_chart(charts.style(px.bar(k, x="libelle", y="pct_alertes", color_discrete_sequence=[COLORS["accent"]], title="Top 10 actif × session par taux d'alerte (%)")), use_container_width=True, key="rank")
        st.dataframe(k.drop(columns=["libelle"]), use_container_width=True, hide_index=True)

with tab_layers:
    lay = cached(postgres.fetch_olap_layers, 60)()
    banner.render(lay)
    if lay.data is not None and not lay.data.empty:
        st.plotly_chart(charts.style(px.bar(lay.data, x="layer_source", y="fenetres", color_discrete_sequence=[COLORS["accent"]], title="Fenêtres par couche (batch = historique, speed = temps réel)"), 300), use_container_width=True, key="layers")
        st.dataframe(lay.data, use_container_width=True, hide_index=True)
        st.caption("Cette comparaison ne tient pas compte de `scored_out_of_sample`.")

with tab_alerts:
    cube2 = cached(postgres.fetch_olap_cube, 60)(oos)
    banner.render(cube2)
    if cube2.data is not None and not cube2.data.empty:
        d = cube2.data
        a = d[(d["g1"] == 0) & (d["g2"] == 0) & (d["g3"] == 1)]
        st.plotly_chart(charts.style(px.bar(a, x="categorie", y="alertes", color="session", title="Alertes par catégorie et session"), 380), use_container_width=True, key="alerts")
