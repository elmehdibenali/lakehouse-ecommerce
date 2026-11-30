"""M1: sales by category (Pareto) and monthly trend."""
from pyspark.sql import Window
from pyspark.sql import functions as F


def _ventes(fact_order_items, dim_product, dim_date):
    dp = dim_product.select("product_id", "category_en", "is_category_unknown")
    dd = dim_date.select(F.col("date_key").alias("order_date_key"), "year_month")
    return (fact_order_items.filter("is_sale")
            .join(F.broadcast(dp), "product_id", "left")
            .join(F.broadcast(dd), "order_date_key", "left"))


def build(fact_order_items, dim_product, dim_date):
    ventes = _ventes(fact_order_items, dim_product, dim_date)
    ca_total = ventes.agg(F.sum("price")).first()[0]

    par_cat = ventes.groupBy("category_en").agg(
        F.round(F.sum("price"), 2).alias("ca"),
        F.count("*").alias("n_lignes"),
        F.countDistinct("order_id").alias("n_commandes"))

    ordre = Window.orderBy(F.col("ca").desc(), F.col("category_en"))
    cumul = ordre.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    pareto = (par_cat.withColumn("part", F.col("ca") / F.lit(ca_total))
        .withColumn("rang", F.row_number().over(ordre))
        .withColumn("part_cumulee", F.sum("part").over(cumul))
        .withColumn("dans_les_80", (F.col("part_cumulee") - F.col("part")) < 0.8)
        .withColumn("perimetre", F.lit("toutes_ventes"))
        .select("rang", "category_en", "ca", "n_lignes", "n_commandes",
                "part", "part_cumulee", "dans_les_80", "perimetre"))

    fen = ventes.filter("in_analysis_window")
    mensuel = (fen.groupBy("year_month", "category_en")
        .agg(F.round(F.sum("price"), 2).alias("ca"), F.countDistinct("order_id").alias("n_commandes"))
        .withColumn("ca_mois", F.sum("ca").over(Window.partitionBy("year_month")))
        .withColumn("part_dans_mois", F.col("ca") / F.col("ca_mois"))
        .withColumn("perimetre", F.lit("fenetre_2017-01_2018-08"))
        .select("year_month", "category_en", "ca", "n_commandes", "ca_mois", "part_dans_mois", "perimetre"))

    return pareto, mensuel
