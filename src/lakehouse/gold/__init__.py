"""Gold layer: star schema (dimensions + facts) and the M1..M6 KPI families."""
from .. import config, io
from . import dimensions, facts, kpi_m1, kpi_m2, kpi_m3, kpi_m4, kpi_m5, kpi_m6, reconciliation

# Only these two Gold tables are stored as Delta (see README.md for why: they are the
# ones a later MERGE/upsert would realistically target). Every other table, including
# fact_order_items, stays Parquet.
DELTA_TABLES = {"dim_customer", "fact_orders"}


def run_gold(spark, silver_dir: str = None, gold_dir: str = None, bronze_dir: str = None):
    silver_dir = silver_dir or config.SILVER
    gold_dir = gold_dir or config.GOLD
    bronze_dir = bronze_dir or config.BRONZE

    def lire_silver(nom):
        return spark.read.parquet(silver_dir + nom)

    def ecrire_gold(df, nom):
        fmt = "delta" if nom in DELTA_TABLES else "parquet"
        return io.write_table(df.coalesce(1), gold_dir + nom, mode="overwrite", format=fmt)

    silver_products = lire_silver("products")
    silver_sellers = lire_silver("sellers")
    silver_customers = lire_silver("customers")
    silver_orders = lire_silver("orders")
    silver_order_items = lire_silver("order_items")
    silver_order_payments = lire_silver("order_payments")
    orders_enriched = lire_silver("orders_enriched")

    dim_date = ecrire_gold(dimensions.build_dim_date(spark), "dim_date")
    dim_product = ecrire_gold(dimensions.build_dim_product(silver_products), "dim_product")
    dim_seller = ecrire_gold(dimensions.build_dim_seller(silver_sellers), "dim_seller")
    dim_customer = ecrire_gold(dimensions.build_dim_customer(silver_customers, silver_orders), "dim_customer")

    fact_order_items = ecrire_gold(
        facts.build_fact_order_items(silver_order_items, orders_enriched), "fact_order_items")
    fact_orders = ecrire_gold(facts.build_fact_orders(orders_enriched), "fact_orders")

    pareto, mensuel = kpi_m1.build(fact_order_items, dim_product, dim_date)
    ecrire_gold(pareto, "kpi_m1_pareto")
    ecrire_gold(mensuel, "kpi_m1_mensuel")

    m2_etat, m2_region = kpi_m2.build(fact_orders)
    ecrire_gold(m2_etat, "kpi_m2_etat")
    ecrire_gold(m2_region, "kpi_m2_region")

    m3_statut, m3_tranche = kpi_m3.build(fact_orders)
    ecrire_gold(m3_statut, "kpi_m3_statut")
    ecrire_gold(m3_tranche, "kpi_m3_tranche")

    m4 = kpi_m4.build(spark, fact_orders)
    ecrire_gold(m4.rfm, "kpi_m4_rfm")
    ecrire_gold(m4.segment, "kpi_m4_segment")
    ecrire_gold(m4.reachat_seuil, "kpi_m4_reachat_seuil")
    ecrire_gold(m4.reachat_cohorte, "kpi_m4_reachat_cohorte")

    quarantine_orders = lire_silver("quarantine_orders")
    m5 = kpi_m5.build(spark, fact_orders, quarantine_orders)
    ecrire_gold(m5.statut, "kpi_m5_statut")
    ecrire_gold(m5.mensuel, "kpi_m5_mensuel")
    ecrire_gold(m5.anomalies, "kpi_m5_anomalies")

    m6 = kpi_m6.build(fact_orders, silver_order_payments)
    ecrire_gold(m6.type, "kpi_m6_type")
    ecrire_gold(m6.combo, "kpi_m6_combo")
    ecrire_gold(m6.echeances, "kpi_m6_echeances")
    ecrire_gold(m6.ecart_paiement, "kpi_m6_ecart_paiement")

    bronze_order_items = spark.read.parquet(bronze_dir + "order_items")
    quarantine_order_items = spark.read.parquet(silver_dir + "quarantine_order_items")
    return reconciliation.check(bronze_order_items, quarantine_order_items, fact_order_items, fact_orders)
