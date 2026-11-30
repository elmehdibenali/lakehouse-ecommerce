"""Revenue reconciliation across Bronze -> quarantine -> Silver -> Gold sales.

Reproduces the headline waterfall checked in 03_gold.ipynb's final cell:
Bronze total, minus quarantine, equals Silver; minus cancelled/unavailable, equals sales.
"""
from pyspark.sql import functions as F

TOL = 0.01


def check(bronze_order_items, quarantine_order_items, fact_order_items, fact_orders, tol: float = TOL):
    ca_bronze = bronze_order_items.agg(F.sum(F.col("price").cast("double"))).first()[0]
    ca_quarantaine = quarantine_order_items.agg(F.sum("price")).first()[0]
    ca_silver = fact_order_items.agg(F.sum("price")).first()[0]
    ca_ventes = fact_order_items.filter("is_sale").agg(F.sum("price")).first()[0]
    ca_ventes_fo = fact_orders.filter("is_sale").agg(F.sum("items_total")).first()[0]
    ca_non_abouties = round(ca_silver - ca_ventes, 2)

    ecarts = {
        "bronze_moins_quarantaine_moins_silver": abs(ca_bronze - ca_quarantaine - ca_silver),
        "ventes_fact_order_items_vs_fact_orders": abs(ca_ventes - ca_ventes_fo),
    }

    return {
        "ca_bronze": ca_bronze,
        "ca_quarantaine": ca_quarantaine,
        "ca_silver": ca_silver,
        "ca_non_abouties": ca_non_abouties,
        "ca_ventes": ca_ventes,
        "ca_ventes_fact_orders": ca_ventes_fo,
        "ecarts": ecarts,
        "ok": all(e <= tol for e in ecarts.values()),
    }
