"""M3: review scores by delivery status/delay bucket, over two review-timing perimeters.

kpi_m3_tranche legitimately ends up with 9 rows, not 10: the combination
(tranche "4_retard_plus_14_j" x perimetre "avis_apres_livraison") has zero reviews.
"""
from pyspark.sql import functions as F

from ..stats import normal_mean_margin


def _tranche_retard():
    d = F.col("delay_days")
    return (F.when(d <= 0, "0_a_l_heure_ou_en_avance")
             .when(d <= 3, "1_retard_1_3_j")
             .when(d <= 7, "2_retard_4_7_j")
             .when(d <= 14, "3_retard_8_14_j")
             .otherwise("4_retard_plus_14_j"))


def _kpi_avis(df, cle):
    agg = df.groupBy(cle).agg(
        F.count("*").alias("n_avis"),
        F.avg("review_score").alias("note_moyenne"),
        F.stddev("review_score").alias("ecart_type"),
        F.avg((F.col("review_score") <= 2).cast("int")).alias("part_notes_1_2"),
        F.avg((F.col("review_score") == 5).cast("int")).alias("part_notes_5"))
    return (normal_mean_margin(agg, "ecart_type", "n_avis", out_col="marge95_note")
            .withColumn("note_moyenne", F.round("note_moyenne", 3))
            .withColumn("ecart_type", F.round("ecart_type", 3))
            .withColumn("part_notes_1_2", F.round("part_notes_1_2", 4))
            .withColumn("part_notes_5", F.round("part_notes_5", 4)))


def build(fact_orders):
    m3_base = (fact_orders
        .filter("order_status = 'delivered' AND in_analysis_window AND has_review")
        .withColumn("tranche_retard", _tranche_retard()))

    m3_t = m3_base.withColumn("statut", F.when(F.col("is_late"), "en_retard").otherwise("a_l_heure"))
    m3_apres = m3_t.filter(
        F.to_date("review_creation_date") >= F.to_date("order_delivered_customer_date"))

    statut_all = _kpi_avis(m3_t, "statut").withColumn("perimetre", F.lit("tous_avis"))
    statut_apr = _kpi_avis(m3_apres, "statut").withColumn("perimetre", F.lit("avis_apres_livraison"))
    tranche_all = _kpi_avis(m3_t, "tranche_retard").withColumn("perimetre", F.lit("tous_avis"))
    tranche_apr = _kpi_avis(m3_apres, "tranche_retard").withColumn("perimetre", F.lit("avis_apres_livraison"))

    return statut_all.unionByName(statut_apr), tranche_all.unionByName(tranche_apr)
