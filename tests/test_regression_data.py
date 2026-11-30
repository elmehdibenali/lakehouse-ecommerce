"""Non-regression checks against the real pipeline output.

Skipped automatically (see conftest.py) when DATA_DIR/raw is absent. Every expected
value below comes from the project's own documented/measured figures
(README.md, docs/gold.md, docs/rapport_final.md) - none are invented here.
"""
import os

import pytest
from pyspark.sql import functions as F

from lakehouse import config

pytestmark = pytest.mark.data


def test_revenue_reconciliation(spark):
    bronze_oi = spark.read.parquet(config.BRONZE + "order_items")
    quarantine_oi = spark.read.parquet(config.SILVER + "quarantine_order_items")
    foi = spark.read.parquet(config.GOLD + "fact_order_items")

    ca_bronze = bronze_oi.agg(F.sum(F.col("price").cast("double"))).first()[0]
    ca_quarantaine = quarantine_oi.agg(F.sum("price")).first()[0]
    ca_silver = foi.agg(F.sum("price")).first()[0]
    ca_ventes = foi.filter("is_sale").agg(F.sum("price")).first()[0]
    ca_non_abouties = ca_silver - ca_ventes

    assert ca_bronze == pytest.approx(13_591_643.70, abs=0.01)
    assert ca_quarantaine == pytest.approx(3_098.61, abs=0.01)
    assert ca_silver == pytest.approx(13_588_545.09, abs=0.01)
    assert ca_non_abouties == pytest.approx(97_242.96, abs=0.01)
    assert ca_ventes == pytest.approx(13_491_302.13, abs=0.01)


@pytest.mark.parametrize("nom,rows,cols", [
    ("fact_order_items", 112_626, 13),
    ("fact_orders", 99_410, 34),
    ("dim_date", 852, 10),
    ("dim_product", 32_951, 12),
    ("dim_seller", 3_095, 7),
    ("dim_customer", 96_067, 7),
])
def test_gold_base_table_shapes(spark, nom, rows, cols):
    df = spark.read.parquet(config.GOLD + nom)
    assert df.count() == rows
    assert len(df.columns) == cols


def test_kpi_m1_pareto_row_count(spark):
    assert spark.read.parquet(config.GOLD + "kpi_m1_pareto").count() == 74


def test_kpi_m4_rfm_row_count(spark):
    assert spark.read.parquet(config.GOLD + "kpi_m4_rfm").count() == 94_961


def test_17_kpi_tables_in_gold():
    kpi_dirs = [d for d in os.listdir(config.GOLD)
                if d.startswith("kpi_") and os.path.isdir(os.path.join(config.GOLD, d))]
    assert len(kpi_dirs) == 17
