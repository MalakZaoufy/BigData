from datetime import datetime, timezone

import pandas as pd
import pytest

from app.data import snapshot
from app.data.result import Result
from app.tools.capture_snapshot import SnapshotRefused, assert_clean, capture_all, env_secret_values

NOW = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize("col", ["full_name", "email", "ip_address", "wallet_address", "wallet_id", "db_password", "api_secret", "access_token"])
def test_refuses_pii_or_secret_column(col):
    with pytest.raises(SnapshotRefused):
        assert_clean(pd.DataFrame({col: ["x"]}), [])


def test_does_not_refuse_innocent_key_columns():
    assert_clean(pd.DataFrame({"asset_key": [1], "risk_key": [2], "symbol": ["BTCUSDT"]}), [])


def test_refuses_env_value_in_cell():
    with pytest.raises(SnapshotRefused):
        assert_clean(pd.DataFrame({"detail": ["connexion avec s3cr3t-valeur-42 ok"]}), ["s3cr3t-valeur-42"])


def test_refuses_env_value_in_dict():
    with pytest.raises(SnapshotRefused):
        assert_clean({"a": {"b": "xx s3cr3t-valeur-42 yy"}}, ["s3cr3t-valeur-42"])


@pytest.mark.parametrize("text", ["AKIAABCDEFGHIJKLMNOP", "password=hunter22", "-----BEGIN RSA PRIVATE KEY-----"])
def test_refuses_secret_patterns(text):
    with pytest.raises(SnapshotRefused):
        assert_clean(pd.DataFrame({"detail": [text]}), [])


def test_env_secret_values_only_secretlike_keys(tmp_path):
    f = tmp_path / ".env"
    f.write_text("POSTGRES_USER=cryptosentinel\nPOSTGRES_PASSWORD=abc-def-123\nRGPD_SALT=salt-salt-1\nCOMPOSE_PROFILES=core\nSHORT_PASSWORD=ab\n")
    vals = env_secret_values(f)
    assert "abc-def-123" in vals and "salt-salt-1" in vals and "cryptosentinel" not in vals and "ab" not in vals


def test_clean_frame_saved_with_as_of_and_data_ts(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    ts = datetime(2026, 12, 13, 17, 7, tzinfo=timezone.utc)
    targets = [lambda: Result(data=pd.DataFrame({"symbol": ["BTCUSDT"]}), source="live", as_of=NOW, name="t1", data_ts=ts)]
    report = capture_all(tmp_path, targets=targets, forbidden=[])
    assert report == {"t1": 1}
    data, as_of = snapshot.load("t1")
    assert as_of == NOW and snapshot.load_data_ts("t1") == ts


def test_non_live_results_are_not_captured(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    targets = [lambda: Result(data=pd.DataFrame({"a": [1]}), source="snapshot", as_of=NOW, name="old"), lambda: Result(error="down", name="gone")]
    assert capture_all(tmp_path, targets=targets, forbidden=[]) == {}
    assert snapshot.load("old") is None


def test_dirty_result_is_refused_and_not_written(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    targets = [lambda: Result(data=pd.DataFrame({"detail": ["leak s3cr3t-valeur-42"]}), source="live", as_of=NOW, name="dirty")]
    with pytest.raises(SnapshotRefused):
        capture_all(tmp_path, targets=targets, forbidden=["s3cr3t-valeur-42"])
    assert snapshot.load("dirty") is None


def test_sampling_limits_rows(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    big = pd.DataFrame({"a": range(12000)})
    capture_all(tmp_path, targets=[lambda: Result(data=big, source="live", as_of=NOW, name="big")], forbidden=[], max_rows=5000)
    assert len(snapshot.load("big")[0]) == 5000


def test_empty_live_frame_does_not_overwrite_good_snapshot(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    snapshot.save("lw", pd.DataFrame({"a": [1, 2]}), NOW)
    empty = Result(data=pd.DataFrame({"a": []}), source="live", as_of=NOW, name="lw")
    assert capture_all(tmp_path, targets=[lambda: empty], forbidden=[]) == {}
    assert len(snapshot.load("lw")[0]) == 2
