from datetime import datetime, timezone

import pandas as pd
import pytest

from app.data import postgres


@pytest.fixture(autouse=True)
def _tmp_snapshots(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))


def _capture(monkeypatch, frame):
    calls = []

    def fake(sql, params=(), **kw):
        calls.append((sql, tuple(params)))
        return frame

    monkeypatch.setattr(postgres, "query", fake)
    return calls


def test_fetch_latest_windows_live_sets_data_ts(monkeypatch):
    df = pd.DataFrame({"symbol": ["BTCUSDT"], "window_start": [pd.Timestamp("2026-12-13 17:07:00")], "pump_score": [0.1]})
    _capture(monkeypatch, df)
    r = postgres.fetch_latest_windows()
    assert r.source == "live" and r.data_ts == datetime(2026, 12, 13, 17, 7, tzinfo=timezone.utc)


def test_alerts_use_params_not_concatenation(monkeypatch):
    calls = _capture(monkeypatch, pd.DataFrame({"created_at": [pd.Timestamp("2026-12-13 17:01:29")]}))
    postgres.fetch_alerts(24, ["PEPEUSDT"], ["Rouge"])
    sql, params = calls[0]
    assert "PEPEUSDT" not in sql and "Rouge" not in sql
    assert ["PEPEUSDT"] in params and ["Rouge"] in params


def test_candles_rejects_unknown_symbol(monkeypatch):
    calls = _capture(monkeypatch, pd.DataFrame())
    r = postgres.fetch_candles("BTCUSDT'; DROP TABLE x;--", 60)
    assert r.source == "empty" and calls == []


def test_query_sets_read_only_and_timeout(monkeypatch):
    seen = {}

    class FakeConn:
        def __init__(self, **kw):
            seen.update(kw)

        def set_session(self, **kw):
            pass

        def cursor(self):
            raise RuntimeError("stop")

        def close(self):
            pass

    monkeypatch.setattr(postgres.psycopg2, "connect", lambda **kw: FakeConn(**kw))
    with pytest.raises(RuntimeError):
        postgres.query("select 1")
    assert "default_transaction_read_only=on" in seen["options"] and "statement_timeout" in seen["options"]
    assert seen["connect_timeout"] <= 3


def test_pg_down_without_snapshot_is_empty(monkeypatch):
    def boom(sql, params=(), **kw):
        raise ConnectionError("refused")

    monkeypatch.setattr(postgres, "query", boom)
    r = postgres.fetch_monitoring_latest()
    assert r.source == "empty" and "refused" in r.error


def test_pg_down_with_snapshot_falls_back(monkeypatch):
    from app.data import snapshot
    snapshot.save("monitoring_latest", pd.DataFrame({"check_name": ["x"]}), datetime(2026, 12, 6, tzinfo=timezone.utc))

    def boom(sql, params=(), **kw):
        raise ConnectionError("refused")

    monkeypatch.setattr(postgres, "query", boom)
    r = postgres.fetch_monitoring_latest()
    assert r.source == "snapshot" and r.as_of.day == 6


def test_empty_table_gives_live_with_empty_frame(monkeypatch):
    _capture(monkeypatch, pd.DataFrame(columns=["symbol", "window_start"]))
    r = postgres.fetch_latest_windows()
    assert r.source == "live" and r.data.empty and r.data_ts is None


def test_olap_filter_is_parametrised(monkeypatch):
    calls = _capture(monkeypatch, pd.DataFrame())
    postgres.fetch_olap_cube(oos_only=True)
    assert "scored_out_of_sample" in calls[0][0]
    calls.clear()
    postgres.fetch_olap_cube(oos_only=False)
    assert "scored_out_of_sample" not in calls[0][0]


def test_window_features_params_and_unknown_symbol(monkeypatch):
    calls = _capture(monkeypatch, pd.DataFrame({"window_start": [pd.Timestamp("2026-12-13 17:01:00")]}))
    r = postgres.fetch_window_features("PEPEUSDT", pd.Timestamp("2026-12-13 17:01:00"))
    sql, params = calls[0]
    assert "PEPEUSDT" not in sql and params[0] == "PEPEUSDT" and r.source == "live"
    calls.clear()
    assert postgres.fetch_window_features("EVIL", pd.Timestamp("2026-12-13")).source == "empty" and calls == []
