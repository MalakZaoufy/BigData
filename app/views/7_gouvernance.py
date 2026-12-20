"""Page 7 — Gouvernance : qualité GX, lignage Marquez, tags RGPD, journaux d'audit et de rétention (agrégats), matrice RBAC."""
from pathlib import Path

import plotly.graph_objects as go
import streamlit as st

from app.data import delta_reader, marquez_client, postgres
from app.data.lineage_layout import layer_nodes
from app.data.rbac_doc import parse_rbac_matrix
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.theme import COLORS

ROOT = Path(__file__).resolve().parents[2]
TAGS = {"PII": "données personnelles directes", "SENSITIVE": "donnée sensible", "PSEUDONYMIZED": "pseudonymisée (SHA-256 + sel)", "PUBLIC_MARKET": "données publiques de marché", "AUDIT_RGPD": "preuve d'audit sans PII"}
LINEAGE_NODE = "dataset:cryptosentinel:analytics_db.analytics.gold_fact_market_windows"

st.title("🔐 Gouvernance, qualité et RGPD")
st.caption("Aucune donnée personnelle n'est lue ni affichée : `compliance_db` n'est jamais interrogée ; les journaux RGPD ne sont montrés qu'en agrégats.")

tab_q, tab_l, tab_t, tab_a, tab_r = st.tabs(["Qualité (GX)", "Lignage", "Tags RGPD", "Audit & rétention", "Matrice RBAC"])

with tab_q:
    gx = cached(postgres.fetch_gx_quality, 60)()
    banner.render(gx)
    if gx.data is not None and not gx.data.empty:
        d = gx.data
        if (d["source_file"] == "dev_preview").any():
            st.warning("Ces lignes sont des **données d'aperçu** (`source_file = dev_preview`, graine `scripts/seed_dev_preview_data.sql`), pas le résultat d'un vrai run Great Expectations. "
                       "Elles seront remplacées par `export_gx_metrics.py` après un run GX.")
        st.plotly_chart(charts.style(go.Figure(go.Bar(x=d["suite_name"], y=d["success_percent"], marker_color=COLORS["accent"], text=d["success_percent"].round(1))).update_yaxes(range=[0, 105], title="% d'attentes réussies"), 320),
                        width="stretch", key="gx")
        st.dataframe(d, width="stretch", hide_index=True)

with tab_l:
    ns = cached(marquez_client.fetch_namespaces, 60)()
    banner.render(ns)
    if ns.data is None or ns.data.empty:
        st.info("Marquez est hors ligne (profil `governance` de Docker Compose) et aucun instantané n'existe : le graphe de lignage n'est pas disponible.")
    else:
        jobs = cached(marquez_client.fetch_jobs, 60)("cryptosentinel")
        if jobs.data is not None:
            st.metric("Jobs suivis", len(jobs.data))
        depth = st.slider("Profondeur", 1, 10, 5)
        lin = cached(marquez_client.fetch_lineage, 60)(LINEAGE_NODE, depth)
        banner.render(lin)
        if isinstance(lin.data, dict) and lin.data["nodes"]:
            ids = [n["id"] for n in lin.data["nodes"]]
            lv = layer_nodes(ids, lin.data["edges"])
            per_level: dict = {}
            pos = {}
            for n in lin.data["nodes"]:
                k = per_level.setdefault(lv[n["id"]], 0)
                per_level[lv[n["id"]]] += 1
                pos[n["id"]] = (lv[n["id"]], -k)
            fig = go.Figure()
            for a, b in lin.data["edges"]:
                if a in pos and b in pos:
                    fig.add_annotation(x=pos[b][0], y=pos[b][1], ax=pos[a][0], ay=pos[a][1], xref="x", yref="y", axref="x", ayref="y", showarrow=True, arrowhead=3, arrowcolor=COLORS["muted"])
            fig.add_trace(go.Scatter(x=[pos[i][0] for i in ids], y=[pos[i][1] for i in ids], mode="markers+text", text=[n["label"].split(".")[-1] for n in lin.data["nodes"]], textposition="top center",
                                     marker=dict(size=14, color=[COLORS["accent"] if n["type"] == "JOB" else COLORS["muted"] for n in lin.data["nodes"]]), hovertext=[n["label"] for n in lin.data["nodes"]], hoverinfo="text"))
            st.plotly_chart(charts.style(fig.update_xaxes(visible=False).update_yaxes(visible=False).update_layout(showlegend=False), 520), width="stretch", key="lineage")
            st.caption("Cyan = job · gris = dataset.")

with tab_t:
    st.markdown("\n".join("- **%s** : %s" % (k, v) for k, v in TAGS.items()))
    ds = cached(marquez_client.fetch_datasets, 60)("cryptosentinel") if (ns.data is not None and not ns.data.empty) else None
    if ds is not None:
        banner.render(ds)
        if ds.data is not None and not ds.data.empty:
            pick = st.multiselect("Filtrer par tag", list(TAGS))
            d = ds.data if not pick else ds.data[ds.data["tags"].apply(lambda t: any(p in t.split(", ") for p in pick))]
            st.dataframe(d, width="stretch", hide_index=True)
    else:
        st.info("Catalogue indisponible (Marquez hors ligne, aucun instantané).")

with tab_a:
    for label, path in [("Journal d'audit (droit à l'oubli)", "gold/gdpr_audit_log"), ("Journal de rétention (purge Bronze > 90 jours)", "gold/gdpr_retention_log")]:
        st.subheader(label)
        r = cached(delta_reader.fetch_gdpr_aggregates, 60)(path)
        banner.render(r)
        if isinstance(r.data, dict):
            if path.endswith("gdpr_retention_log"):
                st.caption("`dry_run = True` : simulation, aucune ligne supprimée (`rows_deleted_total` le confirme).")
            st.json(r.data)
        else:
            if path.endswith("gdpr_audit_log"):
                st.info("Journal absent : il n'est créé que par `gdpr_right_to_be_forgotten.py`, qui SUPPRIME les données d'un trader (DELETE + VACUUM(0), irréversible, sans mode simulation). "
                        "Il n'a pas été exécuté, donc aucun journal n'existe. Aucune donnée n'est inventée.")
            else:
                st.info("Journal absent du lac : aucune exécution enregistrée à ce jour.")

with tab_r:
    m = parse_rbac_matrix(ROOT / "docs" / "governance_rgpd_rbac.md")
    if m.empty:
        st.info("Matrice RBAC introuvable dans `docs/governance_rgpd_rbac.md`.")
    else:
        st.caption("Lue dans `docs/governance_rgpd_rbac.md` §2 (3 rôles × couches).")
        st.dataframe(m, width="stretch", hide_index=True)
