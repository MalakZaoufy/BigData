"""Tests de la surveillance : statuts, PSI, transactions JDBC atomiques, DDL idempotents."""
import math
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from common.jdbc_utils import execute_transaction  # noqa: E402
from observability import checks as ck  # noqa: E402
from observability import monitor_pipeline as mp  # noqa: E402


def test_classify_higher_is_worse():
    assert ck.classify(1, 5, 10) == ck.OK
    assert ck.classify(5, 5, 10) == ck.WARN
    assert ck.classify(10, 5, 10) == ck.CRIT
    assert ck.classify(None, 5, 10) == ck.NO_DATA
    assert ck.classify(float("nan"), 5, 10) == ck.NO_DATA


def test_classify_lower_is_worse():
    assert ck.classify(7, 7, 4, higher_is_worse=False) == ck.OK
    assert ck.classify(6, 7, 4, higher_is_worse=False) == ck.WARN
    assert ck.classify(3, 7, 4, higher_is_worse=False) == ck.CRIT


def test_worst_never_hides_a_problem():
    assert ck.worst([ck.OK, ck.NO_DATA]) == ck.NO_DATA
    assert ck.worst([ck.OK, ck.NO_DATA, ck.WARN]) == ck.WARN
    assert ck.worst([ck.WARN, ck.CRIT, ck.OK]) == ck.CRIT


def test_psi_identical_is_zero_and_shift_is_detected():
    same = [0.1] * 10
    assert ck.psi(same, same) == pytest.approx(0.0)
    shifted = [0.0] * 9 + [1.0]
    assert ck.psi(same, shifted) > 0.25          # dérive forte
    with pytest.raises(ValueError):
        ck.psi([0.5, 0.5], [1.0])


def test_psi_handles_empty_bins():
    value = ck.psi([0.5, 0.5], [1.0, 0.0])        # classe vide : pas de log(0)
    assert math.isfinite(value) and value > 0


def test_splits_and_proportions():
    assert ck.make_splits([0.0, 0.0, 1.0, None]) == [-math.inf, 0.0, 1.0, math.inf]
    assert ck.proportions([1, 3]) == [0.25, 0.75]
    assert ck.proportions([0, 0]) == [0.0, 0.0]


class FakeStatement:
    def __init__(self, fail_on=None):
        self.executed, self.closed, self.fail_on = [], False, fail_on

    def execute(self, sql):
        if sql == self.fail_on:
            raise RuntimeError("échec SQL")
        self.executed.append(sql)

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, st):
        self.st, self.autocommit, self.commits, self.rollbacks, self.closed = st, True, 0, 0, False

    def setAutoCommit(self, v):  # noqa: N802 (API JDBC)
        self.autocommit = v

    def createStatement(self):  # noqa: N802
        return self.st

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def fake_spark(conn):
    class DriverManager:
        @staticmethod
        def getConnection(url, user, password):  # noqa: N802
            return conn
    jvm = type("J", (), {"java": type("Ja", (), {"sql": type("S", (), {"DriverManager": DriverManager})})})
    return type("Spark", (), {"_jvm": jvm})


def test_transaction_commits_once_and_closes():
    st = FakeStatement()
    conn = FakeConnection(st)
    execute_transaction(fake_spark(conn), "u", {"user": "a", "password": "b"}, ["DELETE", "INSERT"])
    assert st.executed == ["DELETE", "INSERT"] and conn.commits == 1 and conn.rollbacks == 0 and conn.closed and st.closed
    assert conn.autocommit is False


def test_transaction_rolls_back_on_error():
    st = FakeStatement(fail_on="INSERT")
    conn = FakeConnection(st)
    with pytest.raises(RuntimeError):
        execute_transaction(fake_spark(conn), "u", {"user": "a", "password": "b"}, ["DELETE", "INSERT"])
    assert conn.commits == 0 and conn.rollbacks == 1 and conn.closed and st.closed


def test_monitoring_ddl_is_idempotent():
    for ddl in mp.DDL:
        up = ddl.upper()
        assert "IF NOT EXISTS" in up or "CREATE OR REPLACE" in up


def test_default_thresholds_are_ordered():
    a = mp.parse_args([])
    for name in ("fresh", "delay", "batch", "null", "psi", "model"):
        assert getattr(a, name + "_warn") < getattr(a, name + "_crit")
