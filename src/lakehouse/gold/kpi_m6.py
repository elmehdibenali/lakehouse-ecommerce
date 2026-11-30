"""M6: payments — by type, by combination of types, by instalment bucket, and discrepancies."""
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class M6Result(NamedTuple):
    type: DataFrame
    combo: DataFrame
    echeances: DataFrame
    ecart_paiement: DataFrame


def _par_type(fact_orders, silver_order_payments):
    sale_ids = fact_orders.filter("is_sale").select("order_id")
    pa_sale = silver_order_payments.join(sale_ids, "order_id", "left_semi")
    tot_n = pa_sale.count()
    tot_v = pa_sale.agg(F.sum("payment_value")).first()[0]
    return (pa_sale.groupBy("payment_type").agg(
            F.count("*").alias("n_paiements"),
            F.countDistinct("order_id").alias("n_commandes"),
            F.round(F.sum("payment_value"), 2).alias("valeur"),
            F.round(F.avg("payment_installments"), 2).alias("echeances_moyennes"))
        .withColumn("part_paiements", F.round(F.col("n_paiements") / tot_n, 4))
        .withColumn("part_valeur", F.round(F.col("valeur") / tot_v, 4))
        .orderBy(F.desc("valeur")))


def _par_combo(fact_orders):
    pay_cmd = fact_orders.filter("is_sale AND has_payment")
    return (pay_cmd.groupBy("payment_types").agg(
            F.count("*").alias("n_commandes"),
            F.round(F.avg("items_total"), 2).alias("panier_moyen"),
            F.round(F.expr("percentile_approx(items_total, 0.5)"), 2).alias("panier_median"),
            F.round(F.avg("payment_total"), 2).alias("paiement_moyen"))
        .orderBy(F.desc("n_commandes")))


def _par_echeances(fact_orders):
    cb = fact_orders.filter("is_sale AND payment_types = 'credit_card'")
    tr = (F.when(F.col("max_installments") <= 1, "1_une_echeance")
           .when(F.col("max_installments") <= 3, "2_2_a_3")
           .when(F.col("max_installments") <= 6, "3_4_a_6")
           .when(F.col("max_installments") <= 10, "4_7_a_10")
           .otherwise("5_11_et_plus"))
    return (cb.withColumn("tranche_echeances", tr).groupBy("tranche_echeances")
        .agg(F.count("*").alias("n_commandes"),
             F.round(F.avg("items_total"), 2).alias("panier_moyen"),
             F.round(F.expr("percentile_approx(items_total, 0.5)"), 2).alias("panier_median"))
        .orderBy("tranche_echeances"))


def _ecart_paiement(fact_orders):
    cmp = (fact_orders.filter("n_items > 0 AND has_payment")
        .withColumn("ecart", F.round(F.col("payment_total") - F.col("items_total") - F.col("freight_total"), 2)))
    ecarts = cmp.filter(F.abs(F.col("ecart")) > 0.01)
    return ecarts.groupBy("payment_types").agg(
        F.count("*").alias("n"),
        F.sum((F.col("ecart") > 0).cast("int")).alias("n_positifs"),
        F.sum((F.col("ecart") < 0).cast("int")).alias("n_negatifs"),
        F.round(F.avg("ecart"), 2).alias("ecart_moyen"),
        F.round(F.min("ecart"), 2).alias("ecart_min"),
        F.round(F.max("ecart"), 2).alias("ecart_max"))


def build(fact_orders, silver_order_payments) -> M6Result:
    return M6Result(
        type=_par_type(fact_orders, silver_order_payments),
        combo=_par_combo(fact_orders),
        echeances=_par_echeances(fact_orders),
        ecart_paiement=_ecart_paiement(fact_orders))
