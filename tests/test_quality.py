import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from lakehouse import quality


# --------------------------------------------------------------------- row count

def test_row_count_check_pass(spark):
    df = spark.createDataFrame([(1,), (2,), (3,)], ["x"])
    c = quality._row_count_check(df, "t", 3)
    assert c.passed
    assert c.observed == 3 and c.expected == 3


def test_row_count_check_fail(spark):
    df = spark.createDataFrame([(1,), (2,)], ["x"])
    c = quality._row_count_check(df, "t", 3)
    assert not c.passed
    assert c.observed == 2 and c.expected == 3


# ------------------------------------------------------------- fully-null column

def test_no_fully_null_column_pass(spark):
    df = spark.createDataFrame([("a", 1), ("b", 2)], ["name", "val"])
    assert quality._no_fully_null_column_check(df, "t").passed


def test_no_fully_null_column_fail(spark):
    schema = StructType([StructField("name", StringType()), StructField("val", IntegerType())])
    df = spark.createDataFrame([("a", None), ("b", None)], schema)
    c = quality._no_fully_null_column_check(df, "t")
    assert not c.passed
    assert c.observed == ["val"]


def test_no_fully_null_column_ignores_meta_columns(spark):
    # A fully-NULL business column must still be caught even when meta columns
    # (which are expected to always be non-null) are present and excluded.
    schema = StructType([StructField("name", StringType()), StructField("val", IntegerType()),
                          StructField("source_file", StringType())])
    df = spark.createDataFrame([("a", None, "f.csv"), ("b", None, "f.csv")], schema)
    c = quality._no_fully_null_column_check(df, "t", ignore_columns=["source_file"])
    assert not c.passed
    assert c.observed == ["val"]


# ---------------------------------------------------------------- key uniqueness

def test_key_unique_pass(spark):
    df = spark.createDataFrame([("o1", 1), ("o1", 2), ("o2", 1)], ["order_id", "item"])
    c = quality._key_unique_check(df, "t", ["order_id", "item"])
    assert c.passed and c.observed == 0


def test_key_unique_fail(spark):
    df = spark.createDataFrame([("o1", 1), ("o1", 1)], ["order_id", "item"])
    c = quality._key_unique_check(df, "t", ["order_id", "item"])
    assert not c.passed
    assert c.observed == 1


# ------------------------------------------------------------------- non-negative

def test_non_negative_pass(spark):
    df = spark.createDataFrame([(1.0,), (0.0,)], ["price"])
    assert quality._non_negative_check(df, "t", "price").passed


def test_non_negative_fail(spark):
    df = spark.createDataFrame([(1.0,), (-5.0,)], ["price"])
    c = quality._non_negative_check(df, "t", "price")
    assert not c.passed
    assert c.observed == 1


# ------------------------------------------------------------- referential integrity

def test_orphan_check_pass(spark):
    child = spark.createDataFrame([("p1",), ("p2",)], ["product_id"])
    parent = spark.createDataFrame([("p1",), ("p2",), ("p3",)], ["product_id"])
    c = quality._orphan_check("x", child, parent, "product_id")
    assert c.passed and c.observed == 0


def test_orphan_check_fail(spark):
    child = spark.createDataFrame([("p1",), ("p9",)], ["product_id"])
    parent = spark.createDataFrame([("p1",)], ["product_id"])
    c = quality._orphan_check("x", child, parent, "product_id")
    assert not c.passed
    assert c.observed == 1


# --------------------------------------------------------------- CA reconciliation

def test_ca_reconciliation_pass():
    assert quality._ca_reconciliation_check("x", 100.0, 10.0, 90.0).passed


def test_ca_reconciliation_fail():
    assert not quality._ca_reconciliation_check("x", 100.0, 10.0, 80.0).passed


# ------------------------------------------------------------------ report/aggregate

def test_report_and_checks_passed_on_mixed_results():
    checks = [quality.Check("a", True, 1, 1), quality.Check("b", False, 2, 3)]
    assert quality.checks_passed(checks) is False
    text = quality.report(checks)
    assert "ECHEC" in text and "b" in text
    assert "1/2" in text


def test_checks_passed_true_when_all_pass():
    checks = [quality.Check("a", True, 1, 1), quality.Check("b", True, 2, 2)]
    assert quality.checks_passed(checks) is True


# ------------------------------------------------------------------- real data

@pytest.mark.data
def test_all_quality_checks_pass_on_real_pipeline_output(spark):
    checks = quality.check_bronze(spark) + quality.check_silver(spark) + quality.check_gold(spark)
    failed = [c for c in checks if not c.passed]
    assert not failed, "\n" + quality.report(checks)
