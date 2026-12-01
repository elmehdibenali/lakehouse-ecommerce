"""Single read/write entrypoints for tables that may be Parquet or Delta.

Delta tables must always be read through read_table, never via a bare
spark.read.parquet: after a MERGE/UPDATE/DELETE, Delta keeps the old data files on
disk (for time travel), so a plain Parquet read would pick them up too and return
wrong or duplicated rows. read_table detects the format itself (by checking for the
table's _delta_log directory), so callers never need to know which tables are Delta.
"""
import os

from pyspark.sql import DataFrame, SparkSession


def is_delta_table(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def read_table(spark: SparkSession, path: str) -> DataFrame:
    if is_delta_table(path):
        return spark.read.format("delta").load(path)
    return spark.read.parquet(path)


def write_table(df: DataFrame, path: str, mode: str = "overwrite", format: str = "parquet") -> DataFrame:
    writer = df.write.format(format).mode(mode)
    if format == "delta" and mode == "overwrite":
        # The pipeline always rebuilds each table from scratch (full refresh), so a
        # schema change between runs is expected to replace the table, not error out.
        writer = writer.option("overwriteSchema", "true")
    writer.save(path)
    return df
