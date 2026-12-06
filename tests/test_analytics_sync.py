"""Tests de la synchro Postgres et de la configuration : fermeture des connexions, DDL idempotents, options JDBC PostgreSQL."""
import importlib.util
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from common import config as cfg  # noqa: E402

_SPEC = importlib.util.spec_from_file_location("sync_gold", os.path.join(os.path.dirname(__file__), "..", "src", "analytics", "sync_gold_to_postgres.py"))
sync = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(sync)


class FakeStatement:
    def __init__(self, fail_on=None):
        self.executed, self.closed, self.fail_on = [], False, fail_on

    def execute(self, ddl):
        if ddl == self.fail_on:
            raise RuntimeError("DDL refusé")
        self.executed.append(ddl)

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, st):
        self.st, self.closed = st, False

    def createStatement(self):  # noqa: N802 (API JDBC)
        return self.st

    def close(self):
        self.closed = True


def fake_spark(conn):
    class DriverManager:
        @staticmethod
        def getConnection(url, user, password):  # noqa: N802
            return conn
    jvm = type("J", (), {"java": type("Ja", (), {"sql": type("S", (), {"DriverManager": DriverManager})})})
    return type("Spark", (), {"_jvm": jvm})


def test_execute_ddl_closes_connection_on_success():
    st = FakeStatement()
    conn = FakeConnection(st)
    sync.execute_ddl(fake_spark(conn), "jdbc:x", {"user": "u", "password": "p"}, ["A", "B"])
    assert st.executed == ["A", "B"] and st.closed and conn.closed


def test_execute_ddl_closes_connection_on_error():
    st = FakeStatement(fail_on="B")
    conn = FakeConnection(st)
    with pytest.raises(RuntimeError):
        sync.execute_ddl(fake_spark(conn), "jdbc:x", {"user": "u", "password": "p"}, ["A", "B", "C"])
    assert st.closed and conn.closed and st.executed == ["A"]


def test_all_ddl_are_idempotent():
    for ddl in [sync.SCHEMA_DDL] + sync.INDEXES:
        assert "IF NOT EXISTS" in ddl.upper()


def test_jdbc_options_are_postgres_not_mysql():
    src = open(sync.__file__, encoding="utf-8").read()
    assert 'reWriteBatchedInserts="true"' in src
    assert 'rewriteBatchedStatements="true"' not in src      # option MySQL, ignorée par PostgreSQL


def test_jdbc_props_required(monkeypatch):
    monkeypatch.delenv("POSTGRES_USER", raising=False)
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(KeyError):
        cfg.jdbc_props(required=True)
    assert cfg.jdbc_props()["user"] == ""
    monkeypatch.setenv("POSTGRES_USER", "u")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p")
    assert cfg.jdbc_props(required=True)["user"] == "u"


def test_config_env_override(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_BUCKET", "autre")
    import importlib
    importlib.reload(cfg)
    assert cfg.GOLD == "s3a://autre/gold"
    monkeypatch.delenv("LAKEHOUSE_BUCKET")
    importlib.reload(cfg)
    assert cfg.GOLD == "s3a://lakehouse/gold"
