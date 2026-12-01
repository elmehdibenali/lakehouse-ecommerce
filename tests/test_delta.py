"""Delta Lake round-trip tests on fabricated data.

Runs in CI (no @pytest.mark.data): uses the same spark fixture as every other
test, which goes through get_spark() -> configure_spark_with_delta_pip(), the
exact code path used in Docker. Proves read_table/write_table, MERGE, version
history and time-travel rollback all work without needing the real dataset.
"""
from delta.tables import DeltaTable

from lakehouse.io import is_delta_table, read_table, write_table


def test_write_table_delta_then_read_table_roundtrip(spark, tmp_path):
    path = str(tmp_path / "t")
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "val"])

    write_table(df, path, format="delta")

    assert is_delta_table(path)
    result = read_table(spark, path)
    assert sorted(r["val"] for r in result.collect()) == ["a", "b"]


def test_write_table_parquet_is_not_detected_as_delta(spark, tmp_path):
    path = str(tmp_path / "t")
    df = spark.createDataFrame([(1, "a")], ["id", "val"])

    write_table(df, path, format="parquet")

    assert not is_delta_table(path)
    assert read_table(spark, path).count() == 1


def test_merge_updates_matched_rows_and_inserts_new_ones(spark, tmp_path):
    path = str(tmp_path / "t")
    initial = spark.createDataFrame([(1, "old"), (2, "keep")], ["id", "val"])
    write_table(initial, path, format="delta")

    incoming = spark.createDataFrame([(1, "new"), (3, "inserted")], ["id", "val"])
    table = DeltaTable.forPath(spark, path)
    (table.alias("t")
          .merge(incoming.alias("s"), "t.id = s.id")
          .whenMatchedUpdate(set={"val": "s.val"})
          .whenNotMatchedInsert(values={"id": "s.id", "val": "s.val"})
          .execute())

    after = {r["id"]: r["val"] for r in read_table(spark, path).collect()}
    assert after == {1: "new", 2: "keep", 3: "inserted"}


def test_describe_history_and_version_as_of_rollback(spark, tmp_path):
    path = str(tmp_path / "t")
    original = spark.createDataFrame([(1, "v0")], ["id", "val"])
    write_table(original, path, format="delta")

    updated = spark.createDataFrame([(1, "v1")], ["id", "val"])
    write_table(updated, path, format="delta")

    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    assert history.count() >= 2

    version_0 = spark.read.format("delta").option("versionAsOf", 0).load(path)
    assert version_0.collect()[0]["val"] == "v0"
    assert read_table(spark, path).collect()[0]["val"] == "v1"

    spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF 0")
    assert read_table(spark, path).collect()[0]["val"] == "v0"

    history_after_restore = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    assert history_after_restore.count() > history.count()
