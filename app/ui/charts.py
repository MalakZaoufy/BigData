"""Graphiques Plotly aux couleurs cohérentes avec le thème."""
import pandas as pd
import plotly.graph_objects as go

from app.ui.theme import COLORS

STATUS_COLORS = {"OK": COLORS["ok"], "WARN": COLORS["warn"], "CRIT": COLORS["crit"], "NO_DATA": COLORS["muted"]}
_LAYOUT = dict(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font=dict(color=COLORS["text"]), margin=dict(l=10, r=10, t=40, b=10), legend=dict(orientation="h"))


def style(fig: go.Figure, height: int = 360) -> go.Figure:
    fig.update_layout(height=height, **_LAYOUT)
    fig.update_xaxes(gridcolor="#1c2530")
    fig.update_yaxes(gridcolor="#1c2530")
    return fig


def candles(df: pd.DataFrame, title: str = "") -> go.Figure:
    """Chandeliers 1 min + volume. Attend window_start, open, high, low, close, volume."""
    fig = go.Figure()
    fig.add_trace(go.Candlestick(x=df["window_start"], open=df["open"], high=df["high"], low=df["low"], close=df["close"], name="Prix",
                                 increasing_line_color=COLORS["accent"], decreasing_line_color=COLORS["muted"]))
    if "volume" in df:
        fig.add_trace(go.Bar(x=df["window_start"], y=df["volume"], name="Volume", marker_color="#1c3a44", yaxis="y2", opacity=0.6))
        fig.update_layout(yaxis2=dict(overlaying="y", side="right", showgrid=False))
    fig.update_layout(title=title, xaxis_rangeslider_visible=False)
    return style(fig)


def gauge(value, title: str, vmax: float = 1.0) -> go.Figure:
    """Jauge 0..vmax ; paliers 0,5 (Orange) et 0,7 (Rouge) = seuils du détecteur."""
    v = None if value is None or pd.isna(value) else float(value)
    fig = go.Figure(go.Indicator(mode="gauge+number", value=v if v is not None else 0, title=dict(text=title), number=dict(valueformat=".2f") if v is not None else dict(suffix=" n/a"),
                                 gauge=dict(axis=dict(range=[0, vmax]), bar=dict(color=COLORS["accent"]),
                                            steps=[dict(range=[0, 0.5], color="#10251c"), dict(range=[0.5, 0.7], color="#33220f"), dict(range=[0.7, vmax], color="#35161a")])))
    return style(fig, 200)


def bar_status(df: pd.DataFrame, x: str, y: str, status: str) -> go.Figure:
    """Barres colorées par statut (le statut figure aussi dans l'info-bulle)."""
    fig = go.Figure(go.Bar(x=df[x], y=df[y], marker_color=[STATUS_COLORS.get(s, COLORS["muted"]) for s in df[status]], text=df[status], hovertext=df[status]))
    return style(fig)
