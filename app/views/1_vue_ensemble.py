"""Page 1 — Vue d'ensemble : schéma Lambda + Médaillon, état des services, volumes par couche, watermark batch, offsets Kafka."""
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app.data import delta_reader, kafka_probe, postgres
from app.ui import banner, charts
from app.ui.cache import cached
from app.ui.components import limit_note, na
from app.ui.theme import COLORS

st.title("🧭 Vue d'ensemble")
st.caption("Architecture Lambda + Médaillon de CryptoSentinel : un flux temps réel (speed) et un flux historique (batch) réunis dans une vue unifiée.")

svc = cached(kafka_probe.probe_services, 10)()
status = dict(zip(svc.data["service"], svc.data["status"], strict=True)) if svc.data is not None else {}


def node_state(*names: str) -> str:
    return "up" if names and all(status.get(n) == "up" for n in names) else "down"


NODES = {  # id: (x, y, libellé, services requis)
    "binance": (0, 1, "Binance<br>WebSocket", ()),
    "kafka": (1, 1, "Kafka", ("Kafka",)),
    "bronze": (2, 2, "Bronze<br>brut", ("MinIO",)),
    "silver": (3, 2, "Silver<br>validé", ("MinIO",)),
    "batch": (4, 2, "Gold batch<br>(Spark)", ("MinIO", "Spark UI")),
    "speed": (3, 0, "Speed layer<br>(Spark Streaming + ML)", ("Kafka", "Spark UI", "MLflow")),
    "unified": (5, 1, "Gold unifié<br>+ cube", ("MinIO",)),
    "pg": (6, 1, "Postgres<br>serving / analytics", ("Postgres",)),
    "ui": (7, 1, "Interface<br>Streamlit", ()),
}
EDGES = [("binance", "kafka"), ("kafka", "bronze"), ("bronze", "silver"), ("silver", "batch"), ("batch", "unified"),
         ("kafka", "speed"), ("speed", "unified"), ("speed", "pg"), ("unified", "pg"), ("pg", "ui")]
fig = go.Figure()
for a, b in EDGES:
    fig.add_annotation(x=NODES[b][0], y=NODES[b][1], ax=NODES[a][0], ay=NODES[a][1], xref="x", yref="y", axref="x", ayref="y",
                       showarrow=True, arrowhead=3, arrowcolor=COLORS["muted"], standoff=22, startstandoff=22)
xs, ys, txt, cols = [], [], [], []
for x, y, label, req in NODES.values():
    up = node_state(*req) == "up" if req else True
    xs.append(x)
    ys.append(y)
    cols.append(COLORS["accent"] if up else COLORS["muted"])
    txt.append("%s<br>%s" % (label, "● en ligne" if up and req else ("○ hors ligne" if req else "")))
marker = dict(size=34, color=cols, line=dict(width=2, color=COLORS["text"]))
fig.add_trace(go.Scatter(x=xs, y=ys, mode="markers+text", text=txt, textposition="bottom center", marker=marker, hoverinfo="text", showlegend=False))
st.plotly_chart(charts.style(fig, 420).update_xaxes(visible=False, range=[-0.6, 7.6]).update_yaxes(visible=False, range=[-0.8, 2.8]), width="stretch", key="schema")
st.caption("Cyan = service joignable à l'instant · gris = hors ligne. Un nœud n'est « en ligne » que si ses services sondés répondent.")

st.subheader("Services")
banner.render(svc)
if svc.data is not None:
    d = svc.data.copy()
    d["état"] = d["status"].map({"up": "● en ligne", "down": "○ hors ligne"})
    st.dataframe(d[["service", "état", "endpoint"]], width="stretch", hide_index=True)

st.subheader("Volumes par couche (Delta sur MinIO)")
vol = cached(delta_reader.fetch_layer_volumes, 60)()
banner.render(vol)
if vol.data is not None and not vol.data.empty:
    v = vol.data
    labels = [na(x) if pd.isna(x) else "{:,}".format(int(x)).replace(",", " ") for x in v["lignes"]]
    fig2 = go.Figure(go.Bar(x=v["couche"], y=v["lignes"], marker_color=COLORS["accent"], text=labels))
    fig2.update_yaxes(type="log", title="lignes (échelle log)")
    st.plotly_chart(charts.style(fig2), width="stretch", key="vol")
    st.dataframe(v.assign(lignes=v["lignes"].map(na)), width="stretch", hide_index=True)
    st.caption("« n/a » : table absente du lac.")

st.subheader("Batch : watermark et retard")
wm = cached(delta_reader.fetch_watermark, 60)()
banner.render(wm)
if isinstance(wm.data, dict):
    wts = datetime.fromisoformat(wm.data["watermark_ts"])
    ref = datetime.now(timezone.utc) if wm.source == "live" else wm.as_of
    c1, c2, c3 = st.columns(3)
    c1.metric("Watermark du dernier batch", wts.strftime("%Y-%m-%d %H:%M UTC"))
    lag_label = "Retard" if wm.source == "live" else "Retard (à la date de l'instantané)"
    c2.metric(lag_label, "%.1f h" % delta_reader.lag_hours(wts, ref))
    c3.metric("Lignes du dernier run", "{:,}".format(wm.data["rows_total"]).replace(",", " "))
limit_note("batch_lag")

st.subheader("Speed layer : fraîcheur des fenêtres")
lw = cached(postgres.fetch_latest_windows, 10)()
banner.render(lw)
if lw.data is not None and not lw.data.empty:
    ref = datetime.now(timezone.utc) if lw.source == "live" else lw.as_of
    lag = postgres.speed_lag(lw.data, ref)
    c1, c2 = st.columns(2)
    c1.metric("Retard max (7 actifs)" if lw.source == "live" else "Retard max (à la date de l'instantané)", "%.0f s" % lag["lag_s"].max())
    c2.metric("Retard médian", "%.0f s" % lag["lag_s"].median())
    st.caption("Définition : heure courante − début de la dernière fenêtre 1 min de `serving.latest_windows`, par symbole. "
               "Elle inclut la durée de la fenêtre (≈ 60 s au mieux) ; ce n'est pas un retard Kafka.")

st.subheader("Kafka")
off = cached(kafka_probe.fetch_offsets, 10)()
banner.render(off)
if off.data is not None and not off.data.empty:
    st.dataframe(off.data.rename(columns={"begin": "offset début", "end": "offset fin", "messages": "messages disponibles"}), width="stretch", hide_index=True)
    st.caption("Le retard du Bronze sur Kafka n'est pas affiché : il dépend des checkpoints du job de streaming, que l'application ne lit pas. "
               "« messages disponibles » = ce que le topic retient encore.")
