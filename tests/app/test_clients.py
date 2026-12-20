from datetime import datetime, timezone

import pandas as pd
import pytest

from app.data import delta_reader, kafka_probe, marquez_client, mlflow_client


@pytest.fixture(autouse=True)
def _tmp_snapshots(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))


# ---------- MLflow ----------
def test_mlflow_experiments_only_project_ones(monkeypatch):
    monkeypatch.setattr(mlflow_client, "_post", lambda path, body: {"experiments": [
        {"experiment_id": "2", "name": "cryptosentinel-pump-dump"}, {"experiment_id": "1", "name": "smoke-test"}]})
    r = mlflow_client.fetch_experiments()
    assert r.source == "live" and list(r.data["name"]) == ["cryptosentinel-pump-dump"]


def test_mlflow_runs_flatten_metrics_and_params(monkeypatch):
    run = {"info": {"run_id": "abc", "status": "FINISHED", "start_time": 1765000000000},
           "data": {"metrics": [{"key": "pr_auc", "value": 0.5}], "params": [{"key": "model", "value": "random_forest"}],
                    "tags": [{"key": "mlflow.runName", "value": "pump_dump_random_forest"}]}}
    monkeypatch.setattr(mlflow_client, "_post", lambda path, body: {"runs": [run]})
    r = mlflow_client.fetch_runs("2")
    row = r.data.iloc[0]
    assert row["run_id"] == "abc" and row["m.pr_auc"] == 0.5 and row["p.model"] == "random_forest" and row["run_name"] == "pump_dump_random_forest"


def test_mlflow_registry_versions(monkeypatch):
    monkeypatch.setattr(mlflow_client, "_get", lambda path, params=None: (
        {"registered_models": [{"name": "cryptosentinel_pump_dump"}]} if "registered-models" in path else
        {"model_versions": [{"name": "cryptosentinel_pump_dump", "version": "1", "current_stage": "Production", "run_id": "r1", "creation_timestamp": 1765000000000}]}))
    r = mlflow_client.fetch_registry()
    assert r.data.iloc[0]["stage"] == "Production" and r.data.iloc[0]["version"] == "1"


def test_mlflow_down_is_empty(monkeypatch):
    def boom(*a, **k):
        raise ConnectionError("refused")

    monkeypatch.setattr(mlflow_client, "_post", boom)
    r = mlflow_client.fetch_experiments()
    assert r.source == "empty" and "refused" in r.error


# ---------- Marquez ----------
def test_marquez_tags_extracted(monkeypatch):
    monkeypatch.setattr(marquez_client, "_get", lambda path, params=None: {"datasets": [
        {"name": "ds1", "tags": ["PII", "SENSITIVE"], "namespace": "cryptosentinel"}, {"name": "ds2", "tags": [], "namespace": "cryptosentinel"}]})
    r = marquez_client.fetch_datasets("cryptosentinel")
    assert r.source == "live" and r.data.loc[r.data["name"] == "ds1", "tags"].iloc[0] == "PII, SENSITIVE"


def test_marquez_down_is_empty(monkeypatch):
    def boom(*a, **k):
        raise ConnectionError("refused")

    monkeypatch.setattr(marquez_client, "_get", boom)
    assert marquez_client.fetch_namespaces().source == "empty"


# ---------- Delta ----------
@pytest.mark.parametrize("path", ["gold/speed_trades_buffer", "checkpoints/x", "gold/_checkpoints/a", "gold/speed_orderbook_buffer", "../etc", "gold/unknown_table"])
def test_delta_rejects_forbidden_paths(path):
    with pytest.raises(PermissionError):
        delta_reader.check_allowed(path)


def test_delta_allows_known_tables():
    delta_reader.check_allowed("gold/_batch_watermark")
    delta_reader.check_allowed("silver/trades")


def test_delta_table_stats_forbidden_path_is_empty_not_raise():
    r = delta_reader.fetch_table_stats("gold/speed_trades_buffer")
    assert r.source == "empty" and "PermissionError" in r.error


def test_lag_hours():
    wm = datetime(2026, 12, 3, 14, 58, tzinfo=timezone.utc)
    assert delta_reader.lag_hours(wm, datetime(2026, 12, 6, 23, 30, tzinfo=timezone.utc)) == pytest.approx(80.53, abs=0.01)


def test_gdpr_aggregates_never_return_raw_rows(monkeypatch):
    df = pd.DataFrame({"trader_id": ["t1", "t2"], "action": ["erase", "erase"], "ts": pd.to_datetime(["2026-12-01", "2026-12-02"], utc=True)})
    monkeypatch.setattr(delta_reader, "_read_table", lambda path, columns=None, filter=None: df)
    r = delta_reader.fetch_gdpr_aggregates("gold/gdpr_audit_log")
    assert "trader_id" not in str(r.data) and r.data["rows"] == 2 and r.data["by_action"] == {"erase": 2}


# ---------- Kafka ----------
def test_kafka_never_commits_or_polls(monkeypatch):
    captured = {}

    class FakeConsumer:
        def __init__(self, **kw):
            captured.update(kw)

        def partitions_for_topic(self, t):
            return {0}

        def beginning_offsets(self, tps):
            return {tp: 0 for tp in tps}

        def end_offsets(self, tps):
            return {tp: 10 for tp in tps}

        def poll(self, *a, **k):
            raise AssertionError("poll interdit")

        def commit(self, *a, **k):
            raise AssertionError("commit interdit")

        def close(self):
            pass

    monkeypatch.setattr(kafka_probe, "KafkaConsumer", FakeConsumer)
    df = kafka_probe._offsets_frame()
    assert captured["enable_auto_commit"] is False and captured["group_id"] is None
    assert set(df["topic"]) == {"binance.trades.raw", "binance.orderbook.raw"} and int(df["end"].iloc[0]) == 10


def test_probe_services_marks_down(monkeypatch):
    monkeypatch.setattr(kafka_probe, "_tcp_up", lambda host, port, timeout=1.0: False)
    monkeypatch.setattr(kafka_probe, "_http_up", lambda url, timeout=1.5: False)
    r = kafka_probe.probe_services()
    assert r.source == "live" and set(r.data["status"]) == {"down"} and len(r.data) >= 6


def test_delta_options_have_short_timeouts_and_no_retries():
    o = delta_reader._options()
    assert o["connect_timeout"] and o["timeout"] and o["max_retries"] == "0"   # MinIO éteint : échec en < 1 s, pas 20 s


def test_layer_volumes_all_tables_failing_is_not_live(monkeypatch, tmp_path):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))

    def boom(path):
        raise OSError("MinIO éteint")

    monkeypatch.setattr(delta_reader, "_table", boom)
    r = delta_reader.fetch_layer_volumes()
    assert r.source == "empty" and "MinIO" in r.error      # jamais un « live » rempli de n/a


def test_layer_volumes_one_missing_table_stays_live(monkeypatch, tmp_path):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    import pyarrow as pa

    class T:
        def get_add_actions(self, flatten=True):
            return pa.table({"num_records": [5, 7]})

        def version(self):
            return 3

    def table(path):
        if path == "gold/ml_training_set":
            raise OSError("absente")
        return T()

    monkeypatch.setattr(delta_reader, "_table", table)
    r = delta_reader.fetch_layer_volumes()
    assert r.source == "live" and r.data["lignes"].isna().sum() == 1 and (r.data["lignes"].dropna() == 12).all()


def test_table_stats_handles_generator_history(monkeypatch, tmp_path):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    import pyarrow as pa

    class T:
        def get_add_actions(self, flatten=True):
            return pa.table({"num_records": [3, 4]})

        def version(self):
            return 9

        def history(self, limit=None):
            yield {"timestamp": 1765000000000}   # deltalake 1.x : générateur, non indexable

    monkeypatch.setattr(delta_reader, "_table", lambda path: T())
    r = delta_reader.fetch_table_stats("bronze/trades")
    assert r.source == "live" and r.data["rows"] == 7 and r.data["version"] == 9 and r.data["last_commit"].startswith("2025-")
