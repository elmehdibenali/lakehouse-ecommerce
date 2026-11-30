"""M5: order status breakdown, monthly non-completion rate (Wilson CI), and anomaly counts."""
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ..stats import wilson_count_ci

NON_FINAUX = ["created", "approved", "invoiced", "processing", "shipped"]


class M5Result(NamedTuple):
    statut: DataFrame
    mensuel: DataFrame
    anomalies: DataFrame


def _statut(fact_orders):
    n_cmd = fact_orders.count()
    return (fact_orders.groupBy("order_status")
        .agg(F.count("*").alias("n"), F.round(F.sum("items_total"), 2).alias("items_total"))
        .withColumn("part", F.round(F.col("n") / n_cmd, 4))
        .orderBy(F.desc("n")))


def _mensuel(fact_orders):
    mensuel_m5 = (fact_orders.filter("in_analysis_window")
        .groupBy(F.date_format("order_purchase_timestamp", "yyyy-MM").alias("year_month"))
        .agg(F.count("*").alias("n_commandes"),
             F.sum((F.col("order_status") == "canceled").cast("int")).alias("n_canceled"),
             F.sum((F.col("order_status") == "unavailable").cast("int")).alias("n_unavailable"))
        .withColumn("n_non_abouties", F.col("n_canceled") + F.col("n_unavailable")))
    mensuel_m5 = wilson_count_ci(mensuel_m5, "n_non_abouties", "n_commandes")

    nf = (fact_orders.filter("in_analysis_window")
        .groupBy(F.date_format("order_purchase_timestamp", "yyyy-MM").alias("year_month"))
        .agg(F.sum(F.col("order_status").isin(*NON_FINAUX).cast("int")).alias("n_non_finaux")))

    return mensuel_m5.join(nf, "year_month").orderBy("year_month")


def _anomalies(spark, fact_orders, quarantine_orders):
    fin_ds = fact_orders.agg(F.max("order_purchase_timestamp")).first()[0]
    non_finaux = (fact_orders.filter(F.col("order_status").isin(*NON_FINAUX))
        .withColumn("age_j", F.datediff(F.lit(fin_ds), F.col("order_purchase_timestamp"))))

    def vieux(statut):
        return non_finaux.filter((F.col("order_status") == statut) & (F.col("age_j") > 60)).count()

    q = quarantine_orders
    rows = [
        ("quarantaine", "delivered_missing_date",
         q.filter("quarantine_reason = 'delivered_missing_date'").count()),
        ("quarantaine", "no_items_inconsistent_status",
         q.filter("quarantine_reason = 'no_items_inconsistent_status'").count()),
        ("indicateur", "canceled_but_delivered", fact_orders.filter("is_canceled_but_delivered").count()),
        ("indicateur", "carrier_before_approval", fact_orders.filter("flag_carrier_before_approval").count()),
        ("indicateur", "delivery_before_carrier", fact_orders.filter("flag_delivery_before_carrier").count()),
        ("indicateur", "shipped_stale_60j", fact_orders.filter("is_shipped_stale").count()),
        ("constat", "invoiced_plus_60j", vieux("invoiced")),
        ("constat", "processing_plus_60j", vieux("processing")),
        ("constat", "approved_plus_60j", vieux("approved")),
    ]
    return spark.createDataFrame(rows, ["famille", "anomalie", "n_commandes"])


def build(spark, fact_orders, quarantine_orders) -> M5Result:
    return M5Result(
        statut=_statut(fact_orders),
        mensuel=_mensuel(fact_orders),
        anomalies=_anomalies(spark, fact_orders, quarantine_orders))
