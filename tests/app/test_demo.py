from datetime import datetime, timezone
from pathlib import Path

import pytest

from app.data import demo_actions
from app.data.demo_actions import ALLOWED_SYMBOLS, DEMO_DURATION, run_demo
from app.data.reconciliation import parse_reconciliation_log
from app.data.sources import Settings

ROOT = Path(__file__).resolve().parents[2]


def settings(enabled: bool) -> Settings:
    return Settings(pg_host="h", pg_port=1, pg_db="d", pg_user="u", pg_password="p", mlflow_url="m", marquez_url="q", minio_endpoint="e", minio_key="k", minio_secret="s",
                    kafka_bootstrap="k:1", spark_ui_url="s", enable_demo_actions=enabled)


class FakeRun:
    def __init__(self):
        self.calls = []

    def __call__(self, argv, **kw):
        self.calls.append((list(argv), kw))

        class P:
            returncode = 0
            stdout = "ok"
            stderr = ""
        return P()


@pytest.fixture(autouse=True)
def fake(monkeypatch):
    f = FakeRun()
    monkeypatch.setattr(demo_actions.subprocess, "run", f)
    demo_actions._pending.clear()
    return f


def test_disabled_by_default_runs_nothing(fake):
    tok = demo_actions.prepare("PEPEUSDT")
    out = run_demo("PEPEUSDT", tok, settings(False), background=False)
    assert out.started is False and "ENABLE_DEMO_ACTIONS" in out.message and fake.calls == []


def test_rejects_symbol_outside_list(fake):
    with pytest.raises(ValueError):
        demo_actions.prepare("BTCUSDT; rm -rf /")
    out = run_demo("EVILUSDT", "abcd", settings(True), background=False)
    assert out.started is False and fake.calls == []


def test_requires_valid_confirmation_token(fake):
    demo_actions.prepare("PEPEUSDT")
    assert run_demo("PEPEUSDT", "faux", settings(True), background=False).started is False
    assert run_demo("PEPEUSDT", "", settings(True), background=False).started is False
    assert fake.calls == []


def test_token_bound_to_symbol(fake):
    tok = demo_actions.prepare("PEPEUSDT")
    assert run_demo("DOGEUSDT", tok, settings(True), background=False).started is False and fake.calls == []


def test_command_is_exact_allowlist_and_no_shell(fake):
    tok = demo_actions.prepare("PEPEUSDT")
    out = run_demo("PEPEUSDT", tok, settings(True), background=False)
    assert out.started is True and isinstance(out.injected_at, datetime) and out.injected_at.tzinfo == timezone.utc
    argvs = [c[0] for c in fake.calls]
    assert argvs[-1] == ["docker", "exec", "cs-binance-ingestor", "python", "/tmp/demo_pump_dump.py", "--symbol", "PEPEUSDT", "--duration", str(DEMO_DURATION)]
    assert all(a[:2] in (["docker", "cp"], ["docker", "exec"]) for a in argvs)
    for _, kw in fake.calls:
        assert kw.get("shell", False) is False and 0 < kw["timeout"] <= 130


def test_double_click_runs_once(fake):
    tok = demo_actions.prepare("PEPEUSDT")
    assert run_demo("PEPEUSDT", tok, settings(True), background=False).started is True
    n = len(fake.calls)
    assert run_demo("PEPEUSDT", tok, settings(True), background=False).started is False
    assert len(fake.calls) == n


def test_expired_token_rejected(fake, monkeypatch):
    tok = demo_actions.prepare("PEPEUSDT")
    sym, _ = demo_actions._pending[tok]
    demo_actions._pending[tok] = (sym, 0.0)
    assert run_demo("PEPEUSDT", tok, settings(True), background=False).started is False and fake.calls == []


def test_allowed_symbols_are_fixed_memecoins():
    assert set(ALLOWED_SYMBOLS) == {"PEPEUSDT", "DOGEUSDT", "SHIBUSDT"} and DEMO_DURATION == 100


def test_container_running_uses_readonly_inspect(fake):
    demo_actions.container_running()
    assert fake.calls[0][0][:3] == ["docker", "inspect", "-f"]


def test_reconciliation_log_parsed():
    r = parse_reconciliation_log(ROOT / "docs" / "verification_logs" / "verify_lambda_reconciliation.txt")
    assert r["n_windows"] == 10 and r["max_rel_diff"] == pytest.approx(1.588e-14, rel=1e-3) and "vwap_deviation" in r["per_feature"]


def test_reconciliation_log_missing(tmp_path):
    assert parse_reconciliation_log(tmp_path / "x.txt") is None
