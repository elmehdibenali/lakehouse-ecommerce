"""Data-quality checks for Bronze, Silver, and Gold.

These are plain PySpark checks (not a third-party framework): row counts against the
project's own audited reference, key uniqueness, non-negative monetary columns,
referential integrity between Gold facts and dimensions, and revenue reconciliation
(reusing lakehouse.gold.reconciliation rather than re-deriving the same formulas).

The `_*_check` functions operate directly on DataFrames and are the unit of testing;
`check_bronze/check_silver/check_gold` just wire them to the right tables and paths.
"""
from dataclasses import dataclass
from typing import Optional

from pyspark.sql import functions as F

from . import config
from .bronze import ATTENDU as BRONZE_ATTENDU
from .gold import reconciliation as gold_reconciliation
from .io import read_table

# Expected shapes for the 6 base Gold tables, measured once and documented in
# README.md / docs/gold.md. Reused by tests/test_regression_data.py so there is a
# single source of truth for these figures.
GOLD_BASE_SHAPES = {
    "fact_order_items": (112_626, 13),
    "fact_orders": (99_410, 34),
    "dim_date": (852, 10),
    "dim_product": (32_951, 12),
    "dim_seller": (3_095, 7),
    "dim_customer": (96_067, 7),
}

SILVER_KEYS = {
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "category_translation": ["product_category_name"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["order_id"],
}

SILVER_NON_NEGATIVE_COLUMNS = {
    "order_items": ["price", "freight_value"],
    "order_payments": ["payment_value"],
}

META_COLUMNS = ["ingestion_ts", "source_file", "batch_id"]


@dataclass
class Check:
    name: str
    passed: bool
    observed: object = None
    expected: object = None
    detail: str = ""


def checks_passed(checks: list) -> bool:
    return all(c.passed for c in checks)


def report(checks: list) -> str:
    lines = []
    for c in checks:
        status = "OK   " if c.passed else "ECHEC"
        line = f"{status} {c.name:55} observe={c.observed!r:>12} attendu={c.expected!r}"
        if c.detail:
            line += f"  ({c.detail})"
        lines.append(line)
    n_fail = sum(1 for c in checks if not c.passed)
    lines.append("")
    lines.append(f"{len(checks) - n_fail}/{len(checks)} contrôles réussis.")
    if n_fail:
        lines.append(f"{n_fail} contrôle(s) en échec (voir ECHEC ci-dessus).")
    return "\n".join(lines)


# --------------------------------------------------------------------------- helpers

def _row_count_check(df, nom: str, attendu: int) -> Check:
    n = df.count()
    return Check(f"{nom}.row_count", n == attendu, n, attendu)


def _no_fully_null_column_check(df, nom: str, ignore_columns=()) -> Check:
    cols = [c for c in df.columns if c not in ignore_columns]
    if not cols:
        return Check(f"{nom}.no_fully_null_column", True, [], [])
    n = df.count()
    nulls = df.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]).first()
    fully_null = [c for c in cols if nulls[c] == n]
    return Check(f"{nom}.no_fully_null_column", len(fully_null) == 0, fully_null, [],
                 "colonnes entièrement NULL")


def _key_unique_check(df, nom: str, key: list) -> Check:
    n = df.count()
    n_dup = n - df.select(*key).distinct().count()
    return Check(f"{nom}.key_unique({','.join(key)})", n_dup == 0, n_dup, 0)


def _non_negative_check(df, nom: str, col: str) -> Check:
    n_neg = df.filter(F.col(col) < 0).count()
    return Check(f"{nom}.{col}_non_negative", n_neg == 0, n_neg, 0)


def _orphan_check(label: str, df_child, df_parent, key) -> Check:
    n_orphans = df_child.join(df_parent, key, "left_anti").count()
    return Check(f"referential_integrity.{label}", n_orphans == 0, n_orphans, 0)


def _ca_reconciliation_check(name: str, ca_a: float, ca_b: float, ca_c: float) -> Check:
    """Check that ca_a - ca_b == ca_c, within tolerance."""
    ecart = abs(ca_a - ca_b - ca_c)
    return Check(name, ecart <= gold_reconciliation.TOL, round(ecart, 6), f"<= {gold_reconciliation.TOL}")


# ------------------------------------------------------------------------- per-layer

def check_bronze(spark, bronze_dir: Optional[str] = None) -> list:
    bronze_dir = bronze_dir or config.BRONZE
    checks = []
    for nom, attendu in BRONZE_ATTENDU.items():
        df = spark.read.parquet(bronze_dir + nom)
        checks.append(_row_count_check(df, f"bronze.{nom}", attendu))
        checks.append(_no_fully_null_column_check(df, f"bronze.{nom}", META_COLUMNS))
    return checks


def check_silver(spark, bronze_dir: Optional[str] = None, silver_dir: Optional[str] = None) -> list:
    bronze_dir = bronze_dir or config.BRONZE
    silver_dir = silver_dir or config.SILVER
    checks = []

    for nom, key in SILVER_KEYS.items():
        df = spark.read.parquet(silver_dir + nom)
        checks.append(_key_unique_check(df, f"silver.{nom}", key))

    for nom, cols in SILVER_NON_NEGATIVE_COLUMNS.items():
        df = spark.read.parquet(silver_dir + nom)
        for c in cols:
            checks.append(_non_negative_check(df, f"silver.{nom}", c))

    bronze_oi = spark.read.parquet(bronze_dir + "order_items")
    quarantine_oi = spark.read.parquet(silver_dir + "quarantine_order_items")
    silver_oi = spark.read.parquet(silver_dir + "order_items")
    ca_bronze = bronze_oi.agg(F.sum(F.col("price").cast("double"))).first()[0]
    ca_quarantaine = quarantine_oi.agg(F.sum("price")).first()[0]
    ca_silver = silver_oi.agg(F.sum("price")).first()[0]
    checks.append(_ca_reconciliation_check(
        "silver.ca_reconciliation.bronze_minus_quarantine_eq_silver", ca_bronze, ca_quarantaine, ca_silver))
    return checks


def check_gold(spark, bronze_dir: Optional[str] = None, silver_dir: Optional[str] = None,
                gold_dir: Optional[str] = None) -> list:
    bronze_dir = bronze_dir or config.BRONZE
    silver_dir = silver_dir or config.SILVER
    gold_dir = gold_dir or config.GOLD
    checks = []

    for nom, (rows, cols) in GOLD_BASE_SHAPES.items():
        df = read_table(spark, gold_dir + nom)
        checks.append(_row_count_check(df, f"gold.{nom}", rows))
        n_cols = len(df.columns)
        checks.append(Check(f"gold.{nom}.column_count", n_cols == cols, n_cols, cols))

    foi = spark.read.parquet(gold_dir + "fact_order_items")
    fo = read_table(spark, gold_dir + "fact_orders")
    dp = spark.read.parquet(gold_dir + "dim_product")
    ds = spark.read.parquet(gold_dir + "dim_seller")
    dc = read_table(spark, gold_dir + "dim_customer")
    dd = spark.read.parquet(gold_dir + "dim_date").select(F.col("date_key").alias("order_date_key"))

    # Referential integrity: every foreign key on a fact must exist in its dimension.
    # Expected orphan count is 0 for all four, as already verified by hand in
    # 03_gold.ipynb's own validation cells; a non-zero count here is a real finding
    # to investigate (e.g. a legitimate new category of orphan row), not a reason to
    # relax the check.
    checks.append(_orphan_check("fact_order_items->dim_product(product_id)", foi, dp, "product_id"))
    checks.append(_orphan_check("fact_order_items->dim_seller(seller_id)", foi, ds, "seller_id"))
    checks.append(_orphan_check("fact_order_items->dim_customer(customer_unique_id)", foi, dc, "customer_unique_id"))
    checks.append(_orphan_check("fact_order_items->dim_date(order_date_key)", foi, dd, "order_date_key"))
    checks.append(_orphan_check("fact_orders->dim_customer(customer_unique_id)", fo, dc, "customer_unique_id"))
    checks.append(_orphan_check("fact_orders->dim_date(order_date_key)", fo, dd, "order_date_key"))

    bronze_oi = spark.read.parquet(bronze_dir + "order_items")
    quarantine_oi = spark.read.parquet(silver_dir + "quarantine_order_items")
    rec = gold_reconciliation.check(bronze_oi, quarantine_oi, foi, fo)
    for label, ecart in rec["ecarts"].items():
        checks.append(Check(f"gold.reconciliation.{label}", ecart <= gold_reconciliation.TOL,
                             round(ecart, 6), f"<= {gold_reconciliation.TOL}"))

    return checks
