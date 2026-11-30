from datetime import datetime, timedelta

from lakehouse.gold.kpi_m4 import _add_sessions


def test_24h_gap_starts_a_new_session(spark):
    t0 = datetime(2018, 1, 1, 12, 0, 0)
    rows = [
        ("c1", "o1", t0, 10.0),
        ("c1", "o2", t0 + timedelta(hours=23, minutes=59), 10.0),   # < 24h after o1: same session
        ("c1", "o3", t0 + timedelta(hours=23, minutes=59) + timedelta(hours=24), 10.0),  # == 24h after o2: new session
    ]
    df = spark.createDataFrame(rows, ["customer_unique_id", "order_id", "order_purchase_timestamp", "items_total"])
    out = _add_sessions(df).orderBy("order_purchase_timestamp").collect()
    assert [r["session_id"] for r in out] == [1, 1, 2]


def test_just_under_24h_gap_stays_in_same_session(spark):
    t0 = datetime(2018, 1, 1, 12, 0, 0)
    rows = [
        ("c1", "o1", t0, 10.0),
        ("c1", "o2", t0 + timedelta(hours=23, minutes=59, seconds=59), 10.0),
    ]
    df = spark.createDataFrame(rows, ["customer_unique_id", "order_id", "order_purchase_timestamp", "items_total"])
    out = _add_sessions(df).orderBy("order_purchase_timestamp").collect()
    assert [r["session_id"] for r in out] == [1, 1]


def test_sessions_are_independent_per_customer(spark):
    t0 = datetime(2018, 1, 1, 12, 0, 0)
    rows = [
        ("c1", "o1", t0, 10.0),
        ("c2", "o2", t0, 10.0),
    ]
    df = spark.createDataFrame(rows, ["customer_unique_id", "order_id", "order_purchase_timestamp", "items_total"])
    out = {r["customer_unique_id"]: r["session_id"] for r in _add_sessions(df).collect()}
    assert out == {"c1": 1, "c2": 1}
