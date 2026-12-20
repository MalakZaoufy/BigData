import time
from datetime import datetime, timezone

import pandas as pd

from app.data import snapshot
from app.data.result import Result, with_fallback
from app.data.sources import Settings, get_settings


def _df():
    return pd.DataFrame({"symbol": ["BTCUSDT"], "close": [1.5]})


def test_live_ok(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    r = with_fallback("t", lambda: _df())
    assert r.source == "live" and r.error is None
    assert abs((datetime.now(timezone.utc) - r.as_of).total_seconds()) < 5
    assert list(r.data["symbol"]) == ["BTCUSDT"]


def test_live_fails_uses_snapshot(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    when = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    snapshot.save("t", _df(), when)

    def boom():
        raise ConnectionError("down")

    r = with_fallback("t", boom)
    assert r.source == "snapshot" and r.as_of == when
    assert list(r.data["close"]) == [1.5]
    assert "down" in r.error


def test_live_timeout_uses_snapshot(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    snapshot.save("t", _df(), datetime(2026, 12, 1, tzinfo=timezone.utc))
    r = with_fallback("t", lambda: time.sleep(3), timeout_s=0.2)
    assert r.source == "snapshot"


def test_nothing_returns_empty(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))

    def boom():
        raise RuntimeError("x")

    r = with_fallback("absent", boom)
    assert isinstance(r, Result) and r.source == "empty" and r.error and r.data is None


def test_snapshot_roundtrip_dict_and_frame(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    when = datetime(2026, 12, 2, tzinfo=timezone.utc)
    snapshot.save("d", {"a": 1}, when)
    snapshot.save("f", _df(), when)
    d, w1 = snapshot.load("d")
    f, w2 = snapshot.load("f")
    assert d == {"a": 1} and w1 == when and w2 == when and len(f) == 1
    assert snapshot.load("missing") is None


def test_settings_repr_hides_secrets(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "sekret-valeur")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "autre-sekret")
    s = get_settings()
    assert isinstance(s, Settings) and s.pg_password == "sekret-valeur"
    assert "sekret" not in repr(s) and "sekret" not in str(s)


def test_settings_defaults(monkeypatch):
    for k in ("MLFLOW_HOST_PORT", "ENABLE_DEMO_ACTIONS"):
        monkeypatch.delenv(k, raising=False)
    s = get_settings()
    assert s.mlflow_url == "http://localhost:5000" and s.enable_demo_actions is False
    monkeypatch.setenv("MLFLOW_HOST_PORT", "5050")
    monkeypatch.setenv("ENABLE_DEMO_ACTIONS", "1")
    s = get_settings()
    assert s.mlflow_url == "http://localhost:5050" and s.enable_demo_actions is True


def test_result_carries_name_and_snapshot_keeps_data_ts(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    ts = datetime(2026, 12, 13, 17, 7, tzinfo=timezone.utc)
    assert with_fallback("nm", lambda: _df()).name == "nm"
    snapshot.save("nm", _df(), datetime(2026, 12, 20, tzinfo=timezone.utc), data_ts=ts)

    def boom():
        raise ConnectionError("x")

    r = with_fallback("nm", boom)
    assert r.source == "snapshot" and r.data_ts == ts and r.name == "nm"


def test_error_message_is_single_line_without_ansi(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))

    def boom():
        raise OSError("Kernel error\n   \x1b[31m↳\x1b[0m Error performing GET http://x\n  caused by")

    r = with_fallback("zz", boom)
    assert "\x1b" not in r.error and "\n" not in r.error and "Error performing GET" in r.error


def test_snapshot_name_cannot_escape_directory(tmp_path, monkeypatch):
    d = tmp_path / "snaps"
    monkeypatch.setenv("SNAPSHOT_DIR", str(d))
    p = snapshot.save("../../evil/../x", {"a": 1}, datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert p.resolve().parent == d.resolve()
    assert not (tmp_path / "evil").exists() and snapshot.load("../../evil/../x")[0] == {"a": 1}
