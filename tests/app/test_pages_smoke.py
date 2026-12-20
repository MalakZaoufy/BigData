"""Rendu de chaque page avec des sources factices (live, vide). Aucune exception ne doit apparaître."""
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from app.data import delta_reader, postgres
from app.data.result import Result

PAGES = str(Path(__file__).resolve().parents[2] / "app" / "pages") + "/"
NOW = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _clean(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    import streamlit as st
    st.cache_data.clear()


def live(df):
    return Result(data=df, source="live", as_of=NOW, data_ts=NOW)


def windows():
    rows = []
    for i, sym in enumerate(postgres.SYMBOLS):
        for m in range(3):
            rows.append(dict(symbol=sym, window_start=pd.Timestamp("2026-12-20 09:5%d:00" % (7 + m)), close=1.0 + i + m / 10, volume=10.0, vwap=1.0, return_1m=0.001, return_5m=0.002,
                             volume_zscore_30m=0.5, buy_pressure_ratio=0.5, realized_vol_15m=0.001, avg_spread_bps=1.0, avg_orderbook_imbalance=0.1,
                             pump_score=0.9 if (sym == "PEPEUSDT" and m == 2) else 0.1, predicted_vol_5m=0.0012, category="Memecoin", market_session="Europe"))
    return pd.DataFrame(rows)


def run(page, **timeout):
    at = AppTest.from_file(PAGES + page, default_timeout=30)
    at.run()
    return at


def test_marche_live(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: live(windows()))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: live(windows().query("symbol == 'PEPEUSDT'")))
    at = run("2_marche_direct.py")
    assert not at.exception
    html_all = " ".join(m.value for m in at.markdown)
    assert "EN DIRECT" in html_all and "Rouge" in html_all and "Vert" in html_all


def test_marche_empty_table(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: live(windows().iloc[0:0]))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: Result(error="down"))
    at = run("2_marche_direct.py")
    assert not at.exception
    assert any("Aucune fenêtre" in w.value for w in at.warning)


def test_marche_all_down(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: Result(error="ConnectionError: refused"))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: Result(error="down"))
    at = run("2_marche_direct.py")
    assert not at.exception
    assert "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)


def alerts():
    return pd.DataFrame([
        dict(alert_id="a1", symbol="PEPEUSDT", window_start=pd.Timestamp("2026-12-20 09:58:00"), pump_score=0.97, predicted_vol_5m=0.005, risk_level="Rouge",
             reason="modèle pump_score=0.97 | <script>alert(1)</script>", created_at=pd.Timestamp("2026-12-20 09:58:31"), updated_at=pd.Timestamp("2026-12-20 09:59:01")),
        dict(alert_id="a2", symbol="DOGEUSDT", window_start=pd.Timestamp("2026-12-20 09:00:00"), pump_score=0.6, predicted_vol_5m=0.004, risk_level="Orange",
             reason="modèle pump_score=0.60", created_at=pd.Timestamp("2026-12-20 09:10:00"), updated_at=pd.Timestamp("2026-12-20 09:10:00")),
    ])


def _patch_alerts(monkeypatch, frame):
    monkeypatch.setattr(postgres, "fetch_alerts", lambda hours=24, symbols=postgres.SYMBOLS, levels=postgres.LEVELS: live(frame))
    monkeypatch.setattr(postgres, "fetch_alert_delay", lambda live_max_s=300: live(pd.DataFrame([dict(live_n=1, replayed_n=1, p50_s=31.0, p95_s=63.0)])))
    monkeypatch.setattr(postgres, "fetch_window_features", lambda s, w: live(windows().query("symbol == 'PEPEUSDT'").tail(1)))


def test_alertes_live(monkeypatch):
    _patch_alerts(monkeypatch, alerts())
    at = run("3_alertes.py")
    assert not at.exception
    html_all = " ".join(m.value for m in at.markdown)
    assert "EN DIRECT" in html_all and "<script>" not in html_all and "31 à 63 s" in html_all


def test_alertes_no_alert_rows(monkeypatch):
    _patch_alerts(monkeypatch, alerts().iloc[0:0])
    at = run("3_alertes.py")
    assert not at.exception and any("Aucune alerte" in i.value for i in at.info)


def test_alertes_pg_down(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_alerts", lambda *a, **k: Result(error="ConnectionError"))
    monkeypatch.setattr(postgres, "fetch_alert_delay", lambda *a, **k: Result(error="ConnectionError"))
    at = run("3_alertes.py")
    assert not at.exception and "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)
