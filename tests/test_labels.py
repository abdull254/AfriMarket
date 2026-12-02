"""
Checks the retraining label rules in retraining/labels.py.

Run: pytest tests/
"""
import datetime as dt
import os
import sys
import types

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "retraining"))
import labels as L  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("label-tests").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


class FakeMySQL:
    """Just enough of pymysql for labels.py: decided cases, scored transactions, case inserts."""

    def __init__(self, cases, scored):
        self.cases, self.scored = cases, scored

    def connect(self, **kwargs):
        return self

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass

    def execute(self, query, params=()):
        if query.startswith("SELECT TransactionID, analyst_decision"):
            self.rows = [(t, d, u) for t, (d, u) in self.cases.items() if d != "PENDING"]
            return len(self.rows)
        if query.startswith("INSERT INTO investigation_cases"):
            _, tid, _ = params
            if tid in self.scored and tid not in self.cases:
                self.cases[tid] = ("PENDING", None)
                return 1
            return 0
        raise AssertionError(query)

    def fetchall(self):
        return self.rows


@pytest.fixture
def mysql(monkeypatch):
    fake = FakeMySQL(
        cases={1: ("DECLINE", dt.datetime(2026, 12, 1, 10)),
               2: ("APPROVE", dt.datetime(2026, 11, 20, 10)),
               3: ("PENDING", None)},
        scored={1, 2, 3, 4, 5})
    monkeypatch.setitem(sys.modules, "pymysql", types.SimpleNamespace(connect=fake.connect))
    monkeypatch.setenv("MYSQL_USER", "u")
    monkeypatch.setenv("MYSQL_PASSWORD", "p")
    return fake


def test_analyst_decisions_replace_dataset_label(spark, mysql):
    labels, recent = L.read_analyst_decisions(since="2026-11-25 00:00:00")
    assert labels == {1: 1, 2: 0}          # PENDING cases are not labels
    assert recent == 1                      # only case 1 was decided after the last retrain
    data = spark.createDataFrame([(1, 0), (2, 1), (3, 0), (4, None)], "TransactionID long, isFraud int")
    out, changed = L.apply_analyst_labels(spark, data, labels)
    got = {r.TransactionID: r.isFraud for r in out.collect()}
    assert got == {1: 1, 2: 0, 3: 0, 4: None}
    assert changed == 2


def test_complaints_open_cases_but_are_not_labels(tmp_path, mysql):
    path = tmp_path / "complaints.csv"
    path.write_text("1,Unauthorized Charge\n4,Suspicious Seller\n5,Wrong Item\n99,Unauthorized Charge\n")
    complaints = L.read_complaints(str(path))
    assert complaints == {1: "Unauthorized Charge", 4: "Suspicious Seller", 99: "Unauthorized Charge"}
    labels, _ = L.read_analyst_decisions()
    opened = L.queue_complaints_for_review(complaints, labels)
    # 1 already has a decided case, 99 was never scored, so only 4 gets a new case,
    # and it is not a label until an analyst decides it.
    assert opened == 1
    assert mysql.cases[4] == ("PENDING", None)
    assert 4 not in L.read_analyst_decisions()[0]
    # Only the reviewed complaint (1, declined) counts; 4 and 99 wait for review.
    assert L.complaint_review_counts(complaints, L.read_analyst_decisions()[0]) == (1, 0, 2)


def test_no_mysql_falls_back_to_dataset_labels(spark, monkeypatch):
    def refuse(**kwargs):
        raise OSError("connection refused")
    monkeypatch.setitem(sys.modules, "pymysql", types.SimpleNamespace(connect=refuse))
    monkeypatch.setenv("MYSQL_USER", "u")
    monkeypatch.setenv("MYSQL_PASSWORD", "p")
    labels, recent = L.read_analyst_decisions()
    assert (labels, recent) == ({}, 0)
    assert L.queue_complaints_for_review({1: "Unauthorized Charge"}, {}) == 0
    data = spark.createDataFrame([(1, 0)], "TransactionID long, isFraud int")
    out, changed = L.apply_analyst_labels(spark, data, labels)
    assert out is data and changed == 0
    assert L.read_complaints("/nonexistent.csv") == {}
