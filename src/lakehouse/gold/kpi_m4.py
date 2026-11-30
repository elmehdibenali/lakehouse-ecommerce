"""M4: loyalty and customer value — repeat-purchase thresholds, RFM segmentation, 90-day cohort."""
from typing import NamedTuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ..constants import HORIZON_REACHAT_J, SEUIL_SESSION_H

SEUILS_REACHAT = [
    ("tout réachat", 0.0),
    ("au moins 1 h", 1 / 24),
    ("au moins 1 jour", 1.0),
    ("au moins 7 jours", 7.0),
    ("au moins 30 jours", 30.0),
]

def _segment_expr():
    return (
        F.when((F.col("score_f") >= 2) & (F.col("score_r") >= 4), "fideles_actifs")
         .when(F.col("score_f") >= 2, "fideles_a_reactiver")
         .when((F.col("score_r") >= 4) & (F.col("score_m") >= 4), "nouveaux_a_forte_valeur")
         .when(F.col("score_r") >= 4, "nouveaux")
         .when(F.col("score_m") >= 4, "occasionnels_a_forte_valeur_a_reactiver")
         .otherwise("occasionnels_inactifs")
    )


class M4Result(NamedTuple):
    rfm: DataFrame
    segment: DataFrame
    reachat_seuil: DataFrame
    reachat_cohorte: DataFrame


def _add_sessions(cmd):
    """New session when gap since the previous order from the same customer >= 24h."""
    w = Window.partitionBy("customer_unique_id").orderBy("order_purchase_timestamp", "order_id")
    return (cmd.select("customer_unique_id", "order_id", "order_purchase_timestamp", "items_total")
        .withColumn("prev_ts", F.lag("order_purchase_timestamp").over(w))
        .withColumn("nouvelle_session",
                    F.when(F.col("prev_ts").isNull(), 1)
                     .when(F.unix_timestamp("order_purchase_timestamp") - F.unix_timestamp("prev_ts")
                           >= SEUIL_SESSION_H * 3600, 1)
                     .otherwise(0))
        .withColumn("session_id", F.sum("nouvelle_session").over(
            w.rowsBetween(Window.unboundedPreceding, Window.currentRow))))


def _rfm(spark, cmd_s):
    fin_ventes = cmd_s.agg(F.max("order_purchase_timestamp")).first()[0]
    ref = F.date_add(F.to_date(F.lit(fin_ventes)), 1)

    rfm = (cmd_s.groupBy("customer_unique_id")
        .agg(F.max("session_id").alias("frequence"),
             F.round(F.sum("items_total"), 2).alias("montant"),
             F.max("order_purchase_timestamp").alias("derniere_commande"))
        .withColumn("recence_j", F.datediff(ref, F.to_date("derniere_commande"))))

    q_r = rfm.select(F.expr("percentile_approx(recence_j, array(0.2, 0.4, 0.6, 0.8))")).first()[0]
    q_m = rfm.select(F.expr("percentile_approx(montant, array(0.2, 0.4, 0.6, 0.8))")).first()[0]

    rec, mon = F.col("recence_j"), F.col("montant")
    score_r = (F.when(rec <= q_r[0], 5).when(rec <= q_r[1], 4).when(rec <= q_r[2], 3)
                .when(rec <= q_r[3], 2).otherwise(1))
    score_m = (F.when(mon <= q_m[0], 1).when(mon <= q_m[1], 2).when(mon <= q_m[2], 3)
                .when(mon <= q_m[3], 4).otherwise(5))
    score_f = F.when(F.col("frequence") >= 3, 3).otherwise(F.col("frequence")).cast("int")

    rfm_s = (rfm.withColumn("score_r", score_r).withColumn("score_m", score_m).withColumn("score_f", score_f))
    rfm_s = rfm_s.withColumn("segment", _segment_expr()).select(
        "customer_unique_id", "frequence", "montant", "derniere_commande",
        "recence_j", "score_r", "score_f", "score_m", "segment")
    return rfm_s, fin_ventes


def _segment(rfm_s):
    n_tot = rfm_s.count()
    ca_tot = rfm_s.agg(F.sum("montant")).first()[0]
    return (rfm_s.groupBy("segment").agg(
            F.count("*").alias("n_clients"),
            F.round(F.sum("montant"), 2).alias("ca"),
            F.round(F.avg("montant"), 2).alias("montant_moyen"),
            F.round(F.avg("recence_j"), 1).alias("recence_moyenne"),
            F.round(F.avg("frequence"), 3).alias("frequence_moyenne"))
        .withColumn("part_clients", F.round(F.col("n_clients") / n_tot, 4))
        .withColumn("part_ca", F.round(F.col("ca") / ca_tot, 4))
        .orderBy(F.desc("ca")))


def _reachat_seuil(spark, clients):
    clients2 = clients.withColumn(
        "ecart_premiere_derniere_j",
        (F.unix_timestamp("derniere_commande") - F.unix_timestamp("premiere_commande")) / 86400)
    n_tot = clients.count()
    rows = []
    for libelle, s in SEUILS_REACHAT:
        n = clients2.filter((F.col("n_commandes") >= 2) & (F.col("ecart_premiere_derniere_j") >= s)).count()
        rows.append((libelle, s, n, round(n / n_tot, 4)))
    return spark.createDataFrame(rows, ["seuil", "jours", "n_clients_reacheteurs", "taux_reachat"])


def _reachat_cohorte(spark, cmd, clients, fin_ventes, horizon=HORIZON_REACHAT_J):
    cohorte = clients.filter(
        F.unix_timestamp("premiere_commande") <= F.unix_timestamp(F.lit(fin_ventes)) - horizon * 86400)

    apres = (cmd.select("customer_unique_id", F.col("order_purchase_timestamp").alias("ts"))
        .join(clients.select("customer_unique_id", "premiere_commande"), "customer_unique_id")
        .withColumn("delta_j", (F.unix_timestamp("ts") - F.unix_timestamp("premiere_commande")) / 86400))

    revenus = (apres.filter(f"delta_j >= 1 AND delta_j <= {horizon}")
        .select("customer_unique_id").distinct().withColumn("rev", F.lit(1)))

    c = cohorte.join(revenus, "customer_unique_id", "left").fillna({"rev": 0})

    return (c.groupBy(F.date_format("premiere_commande", "yyyy-MM").alias("mois_premiere_commande"))
        .agg(F.count("*").alias("n_clients"), F.round(F.avg("rev"), 4).alias("taux_reachat_90j"))
        .withColumn("horizon_j", F.lit(horizon))
        .withColumn("fin_reference", F.lit(str(fin_ventes))))


def build(spark, fact_orders) -> M4Result:
    cmd = fact_orders.filter("is_sale")

    clients = cmd.groupBy("customer_unique_id").agg(
        F.count("*").alias("n_commandes"),
        F.min("order_purchase_timestamp").alias("premiere_commande"),
        F.max("order_purchase_timestamp").alias("derniere_commande"))

    reachat_seuil = _reachat_seuil(spark, clients)

    cmd_s = _add_sessions(cmd)
    rfm_s, fin_ventes = _rfm(spark, cmd_s)
    segment = _segment(rfm_s)
    reachat_cohorte = _reachat_cohorte(spark, cmd, clients, fin_ventes)

    return M4Result(rfm=rfm_s, segment=segment, reachat_seuil=reachat_seuil,
                     reachat_cohorte=reachat_cohorte)
