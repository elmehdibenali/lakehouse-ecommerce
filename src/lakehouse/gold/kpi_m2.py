"""M2: delivery delay, by state and by macro-region, with a Wilson 95% CI on the late rate."""
from pyspark.sql import functions as F

from ..constants import region_col
from ..stats import wilson_rate_ci


def _base(fact_orders):
    livrees = fact_orders.filter("order_status = 'delivered' AND in_analysis_window")
    return (livrees
        .withColumn("region", region_col(F.col("customer_state")))
        .withColumn("delai_promis_j",
                    (F.unix_timestamp("order_estimated_delivery_date")
                     - F.unix_timestamp("order_purchase_timestamp")) / 86400))


def _kpi_livraison(df, cle):
    agg = df.groupBy(cle).agg(
        F.count("*").alias("n_commandes"),
        F.round(F.avg("delivery_days"), 2).alias("delai_moyen"),
        F.round(F.expr("percentile_approx(delivery_days, 0.5)"), 2).alias("delai_median"),
        F.round(F.expr("percentile_approx(delivery_days, 0.9)"), 2).alias("delai_p90"),
        F.round(F.avg("delai_promis_j"), 2).alias("delai_promis_moyen"),
        F.avg(F.col("is_late").cast("int")).alias("taux_retard"))
    out = wilson_rate_ci(agg, "taux_retard", "n_commandes")
    return out.withColumn("taux_retard", F.round(F.col("taux_retard"), 4))


def build(fact_orders):
    base = _base(fact_orders)
    m2_etat = _kpi_livraison(base, "customer_state").withColumn("region", region_col(F.col("customer_state")))
    m2_region = _kpi_livraison(base, "region")
    return m2_etat, m2_region
