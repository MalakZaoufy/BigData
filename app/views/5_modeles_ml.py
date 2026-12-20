"""Page 5 — Modèles ML : runs MLflow, PR-AUC (métrique primaire), RF/GBT, importance des features, Registry, seuils précision/rappel."""
import re

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app.data import mlflow_client
from app.data.honesty import METRIC_DECIMALS
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import limit_note, na
from app.ui.theme import COLORS

st.title("🤖 Modèles ML")
st.caption("Valeurs lues dans MLflow (API REST). La métrique primaire est la PR-AUC : les classes sont très déséquilibrées, l'accuracy serait trompeuse.")

with st.expander("Comment le test est construit (split chronologique et embargo de 15 min)"):
    st.markdown("- **Split chronologique** : les données avant la coupure (2026-10-13) servent à l'entraînement, celles d'après au test. Un tirage aléatoire ferait fuiter le futur dans l'entraînement.\n"
                "- **Embargo de 15 min** : les fenêtres des 15 minutes avant la coupure sont écartées de l'entraînement, car leur label regarde 15 minutes en avant, dans la période de test.\n"
                "- Sources : `docs/m2_progress.md`, `src/ml/prepare_training_data.py`.")

exps = cached(mlflow_client.fetch_experiments, 30)()
banner.render(exps)
if exps.data is None or exps.data.empty:
    st.info("MLflow indisponible et aucun instantané : aucune valeur n'est inventée.")
    st.stop()

names = sorted(exps.data["name"], key=lambda n: ("pump" not in n, n))  # détecteur de pump en premier
name = st.selectbox("Expérience", names)
eid = exps.data.loc[exps.data["name"] == name, "experiment_id"].iloc[0]
runs = cached(mlflow_client.fetch_runs, 30)(eid)
banner.render(runs)
reg = cached(mlflow_client.fetch_registry, 30)()
df = runs.data

st.subheader("Version en Production (Registry)")
if reg.data is not None and not reg.data.empty:
    prod = reg.data[reg.data["stage"] == "Production"]
    st.dataframe(prod, width="stretch", hide_index=True)
    st.caption("Les versions Staging sont listées ci-dessous.")
    with st.expander("Toutes les versions"):
        st.dataframe(reg.data, width="stretch", hide_index=True)
else:
    prod = pd.DataFrame()
    st.info("Registry indisponible.")

if df is None or df.empty:
    st.info("Aucun run pour cette expérience.")
    st.stop()

if not prod.empty and "m.pr_auc" in df:
    st.subheader("Métriques du modèle en Production")
    for p in prod.itertuples():
        row = df[df["run_id"] == p.run_id]
        if row.empty:
            continue
        r = row.iloc[0]
        cols = st.columns(4)
        shown = [("PR-AUC test (primaire)", "m.pr_auc"), ("PR-AUC validation croisée", "m.cv_pr_auc"), ("PR-AUC sur positifs réels", "m.test_real_pr_auc"), ("Précision sur positifs réels", "m.test_real_precision")]
        for c, (label, key) in zip(cols, shown, strict=True):
            c.metric(label, na(None) if key not in r or pd.isna(r[key]) else "%.*f" % (METRIC_DECIMALS, r[key]))
        st.caption("Modèle %s v%s, run %s." % (p.model, p.version, p.run_id[:8]))

st.subheader("Runs")
metric_cols = [c for c in df.columns if c.startswith("m.")]
preferred = ["m.pr_auc", "m.cv_pr_auc", "m.test_real_pr_auc", "m.test_all_f1", "m.test_real_f1", "m.test_real_precision", "m.test_real_recall", "m.rmse", "m.naive_persistence_rmse", "m.test_r2", "m.mae"]
view_cols = ["run_name", "status", "start_time", "run_id"] + [c for c in preferred if c in metric_cols]
fmt = {c: st.column_config.NumberColumn(format="%%.%df" % METRIC_DECIMALS) for c in view_cols if c.startswith("m.")}
st.dataframe(df[view_cols], width="stretch", hide_index=True, column_config=fmt)
failed = int((df["status"] != "FINISHED").sum())
if failed:
    st.caption("%d run(s) non terminé(s) (FAILED/…) : anciens échecs conservés tels quels." % failed)

if "m.pr_auc" in df and df["run_name"].str.contains("random_forest|gbt", regex=True).any():
    st.subheader("Comparaison RF / GBT (dernier run de chaque modèle)")
    last = df.dropna(subset=["m.pr_auc"]).sort_values("start_time", ascending=False).drop_duplicates("run_name")
    fig = go.Figure()
    for key, label in [("m.pr_auc", "PR-AUC test (tous)"), ("m.cv_pr_auc", "PR-AUC validation croisée"), ("m.test_real_pr_auc", "PR-AUC positifs réels")]:
        if key in last:
            fig.add_trace(go.Bar(x=last["run_name"], y=last[key], name=label))
    st.plotly_chart(charts.style(fig), width="stretch", key="cmp")
    st.caption("La PR-AUC « tous » est portée en grande partie par les épisodes synthétiques ; celle sur positifs réels repose sur très peu d'exemples.")
    limit_note("pump_precision_real")
    limit_note("synthetic_share")

pr = {}
for c in metric_cols:
    m = re.match(r"m\.real_(precision|recall)_at_([0-9.]+)$", c)
    if m:
        pr.setdefault(m.group(1), {})[float(m.group(2))] = c
if pr and prod is not None and not prod.empty:
    r = df[df["run_id"] == prod.iloc[0]["run_id"]]
    if not r.empty:
        r = r.iloc[0]
        st.subheader("Précision et rappel selon le seuil (positifs réels, run en Production)")
        fig2 = go.Figure()
        for kind, label, color in [("precision", "Précision", COLORS["accent"]), ("recall", "Rappel", COLORS["muted"])]:
            ts = sorted(pr.get(kind, {}))
            fig2.add_trace(go.Scatter(x=ts, y=[r[pr[kind][t]] for t in ts], name=label, mode="lines+markers", line=dict(color=color)))
        fig2.update_layout(xaxis_title="seuil de score", yaxis_title="valeur")
        st.plotly_chart(charts.style(fig2), width="stretch", key="pr")

if not prod.empty:
    imp = cached(mlflow_client.fetch_feature_importance, 60)(prod.iloc[0]["run_id"])
    if imp.data is not None and not imp.data.empty:
        st.subheader("Importance des features (run en Production)")
        banner.render(imp)
        d = imp.data.sort_values("importance")
        st.plotly_chart(charts.style(go.Figure(go.Bar(x=d["importance"], y=d["feature"], orientation="h", marker_color=COLORS["accent"]))), width="stretch", key="imp")
