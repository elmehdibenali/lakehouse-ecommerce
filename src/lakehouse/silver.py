"""Silver layer: typing, cleaning rules, quarantine, and the orders_enriched fact base.

Rule numbers (R1..R14) match the ones documented in docs/silver.md and used in the
02_silver.ipynb audit trail, so behaviour can be cross-checked cell by cell.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from . import config

META = ["ingestion_ts", "source_file", "batch_id"]

TABLES = ["customers", "geolocation", "order_items", "order_payments",
          "order_reviews", "orders", "products", "sellers", "category_translation"]

TYPES = {
    "orders": {"order_purchase_timestamp": "timestamp", "order_approved_at": "timestamp",
               "order_delivered_carrier_date": "timestamp",
               "order_delivered_customer_date": "timestamp",
               "order_estimated_delivery_date": "timestamp"},
    "order_items": {"order_item_id": "int", "shipping_limit_date": "timestamp",
                    "price": "double", "freight_value": "double"},
    "order_payments": {"payment_sequential": "int", "payment_installments": "int",
                       "payment_value": "double"},
    "order_reviews": {"review_score": "int", "review_creation_date": "timestamp",
                      "review_answer_timestamp": "timestamp"},
    "products": {"product_name_lenght": "int", "product_description_lenght": "int",
                 "product_photos_qty": "int", "product_weight_g": "double",
                 "product_length_cm": "double", "product_height_cm": "double",
                 "product_width_cm": "double"},
    "geolocation": {"geolocation_lat": "double", "geolocation_lng": "double"},
}

# Silver: an order "delivered" with no delivery-related date, or with no items despite
# a non-terminal status, is quarantined rather than kept (R6).
SEUIL_SHIPPED_JOURS = 60
FENETRE_DEBUT = "2017-01-01"
FENETRE_FIN = "2018-09-01"  # upper bound exclusive: window covers up to 2018-08-31

# Brazil bounding box used to discard impossible geolocation points (R4).
LAT_MIN, LAT_MAX, LNG_MIN, LNG_MAX = -34, 6, -74, -34


def appliquer_r1(df, nom: str):
    """R1: empty strings -> NULL, then safe typing via try_cast for declared columns."""
    types = TYPES.get(nom, {})
    colonnes = []
    for c in df.columns:
        if c in META:
            colonnes.append(F.col(c))
        elif c in types:
            colonnes.append(F.expr(f"try_cast(nullif(trim({c}), '') AS {types[c]})").alias(c))
        else:
            colonnes.append(F.expr(f"nullif(trim({c}), '')").alias(c))
    return df.select(*colonnes)


def silver_translation(spark, bronze_dir: str):
    """R8 (part 1): add the 2 missing category translations, flagged is_manual."""
    base = (appliquer_r1(spark.read.parquet(bronze_dir + "category_translation"), "category_translation")
            .withColumn("is_manual", F.lit(False)))
    manuelles = (spark.createDataFrame(
            [("pc_gamer", "pc_gamer"),
             ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_and_food_preparers")],
            ["product_category_name", "product_category_name_english"])
        .join(base, "product_category_name", "left_anti")
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source_file", F.lit("manual"))
        .withColumn("batch_id", F.lit("manual"))
        .withColumn("is_manual", F.lit(True)))
    return base.unionByName(manuelles)


def silver_products(spark, translation, bronze_dir: str):
    """R8 (part 2) and R9: unknown category flag + translation join, zero-weight -> NULL."""
    p = appliquer_r1(spark.read.parquet(bronze_dir + "products"), "products")
    t = translation.select("product_category_name",
                            F.col("product_category_name_english").alias("category_en"))
    return (p
        .withColumn("is_category_unknown", F.col("product_category_name").isNull())
        .withColumn("product_category_name", F.coalesce("product_category_name", F.lit("unknown")))
        .join(t, "product_category_name", "left")
        .withColumn("category_en", F.coalesce("category_en", F.lit("unknown")))
        .withColumn("product_weight_g",
                    F.when(F.col("product_weight_g") == 0, F.lit(None).cast("double"))
                     .otherwise(F.col("product_weight_g"))))


def build_orders(spark, bronze_dir: str):
    """R5/R6/R7/R11/R14: derived flags, quarantine split. Returns (orders_silver, quarantine_orders)."""
    flag = lambda cond: F.coalesce(cond, F.lit(False))

    orders_r1 = appliquer_r1(spark.read.parquet(bronze_dir + "orders"), "orders")
    fin_dataset = orders_r1.agg(F.max("order_purchase_timestamp")).first()[0]

    avec_produits = (spark.read.parquet(bronze_dir + "order_items").select("order_id").distinct()
                     .withColumn("has_items", F.lit(True)))

    achat, appro = F.col("order_purchase_timestamp"), F.col("order_approved_at")
    transp, livr = F.col("order_delivered_carrier_date"), F.col("order_delivered_customer_date")
    estim, statut = F.col("order_estimated_delivery_date"), F.col("order_status")

    o = (orders_r1
        .join(avec_produits, "order_id", "left")
        .withColumn("has_items", F.coalesce("has_items", F.lit(False)))
        .withColumn("is_sale", F.col("has_items") & ~statut.isin("canceled", "unavailable"))
        .withColumn("is_shipped_stale",
                    (statut == "shipped") & livr.isNull()
                    & (F.datediff(F.lit(fin_dataset), achat) > SEUIL_SHIPPED_JOURS))
        .withColumn("flag_carrier_before_approval", flag(transp < appro))
        .withColumn("flag_delivery_before_carrier", flag(livr < transp))
        .withColumn("is_canceled_but_delivered", (statut == "canceled") & livr.isNotNull())
        .withColumn("delivery_days", F.round((F.unix_timestamp(livr) - F.unix_timestamp(achat)) / 86400, 2))
        .withColumn("delay_days", F.datediff(F.to_date(livr), F.to_date(estim)))
        .withColumn("is_late", F.col("delay_days") > 0)
        .withColumn("in_analysis_window",
                    (achat >= F.lit(FENETRE_DEBUT).cast("timestamp"))
                    & (achat < F.lit(FENETRE_FIN).cast("timestamp")))
        .withColumn("quarantine_reason",
                    F.when((statut == "delivered") & (appro.isNull() | transp.isNull() | livr.isNull()),
                           "delivered_missing_date")
                     .when(~F.col("has_items") & statut.isin("created", "invoiced", "shipped"),
                           "no_items_inconsistent_status")))

    quarantaine_orders = o.filter(F.col("quarantine_reason").isNotNull())
    orders_silver = o.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    return orders_silver, quarantaine_orders


def separer(df, ids_silver):
    """Split a detail table by whether its order_id belongs to a non-quarantined order."""
    return (df.join(ids_silver, "order_id", "left_semi"),
            df.join(ids_silver, "order_id", "left_anti"))


def build_order_items(spark, bronze_dir: str, ids_silver):
    items_r1 = appliquer_r1(spark.read.parquet(bronze_dir + "order_items"), "order_items")
    return separer(items_r1, ids_silver)


def build_order_payments(spark, bronze_dir: str, ids_silver):
    """R10: zero/undefined-value flags, 'not_defined' -> 'unknown'. No rows dropped here."""
    pay_r1 = appliquer_r1(spark.read.parquet(bronze_dir + "order_payments"), "order_payments")
    pay = (pay_r1
        .withColumn("is_zero_value", F.col("payment_value") <= 0)
        .withColumn("is_zero_installments", F.col("payment_installments") <= 0)
        .withColumn("is_undefined_type", F.col("payment_type") == "not_defined")
        .withColumn("payment_type",
                    F.when(F.col("payment_type") == "not_defined", "unknown").otherwise(F.col("payment_type")))
        .withColumn("is_anomalous_payment",
                    F.col("is_zero_value") | F.col("is_zero_installments") | F.col("is_undefined_type")))
    return separer(pay, ids_silver)


def build_order_reviews(spark, bronze_dir: str, ids_silver):
    """R2: keep the latest review per order. R3: has_comment flag."""
    rev_r1 = appliquer_r1(spark.read.parquet(bronze_dir + "order_reviews"), "order_reviews")
    w = Window.partitionBy("order_id").orderBy(F.col("review_answer_timestamp").desc(),
                                                F.col("review_id").desc())
    rev = (rev_r1
        .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        .withColumn("has_comment",
                    F.col("review_comment_title").isNotNull() | F.col("review_comment_message").isNotNull()))
    return separer(rev, ids_silver)


def build_geolocation(spark, bronze_dir: str):
    """R4: exact-dup removal, Brazil bounding-box filter, average per zip prefix."""
    geo_r1 = appliquer_r1(spark.read.parquet(bronze_dir + "geolocation"), "geolocation")
    geo_dedup = geo_r1.drop(*META).dropDuplicates()
    geo_ok = geo_dedup.filter(F.col("geolocation_lat").between(LAT_MIN, LAT_MAX)
                              & F.col("geolocation_lng").between(LNG_MIN, LNG_MAX))
    return (geo_ok.groupBy("geolocation_zip_code_prefix")
        .agg(F.avg("geolocation_lat").alias("lat"),
             F.avg("geolocation_lng").alias("lng"),
             F.count("*").alias("n_points"))
        .withColumnRenamed("geolocation_zip_code_prefix", "zip_code_prefix"))


def build_customers_sellers_geo(spark, bronze_dir: str, geo_silver):
    """R12: left-join customers/sellers to the averaged geolocation, flag has_geo."""
    g = geo_silver.select("zip_code_prefix", "lat", "lng")

    cust_base = appliquer_r1(spark.read.parquet(bronze_dir + "customers"), "customers")
    sel_base = appliquer_r1(spark.read.parquet(bronze_dir + "sellers"), "sellers")

    cust_geo = (cust_base.join(g, cust_base.customer_zip_code_prefix == g.zip_code_prefix, "left")
                .withColumn("has_geo", F.col("lat").isNotNull())
                .withColumnRenamed("lat", "customer_lat").withColumnRenamed("lng", "customer_lng")
                .drop("zip_code_prefix"))
    sel_geo = (sel_base.join(g, sel_base.seller_zip_code_prefix == g.zip_code_prefix, "left")
               .withColumn("has_geo", F.col("lat").isNotNull())
               .withColumnRenamed("lat", "seller_lat").withColumnRenamed("lng", "seller_lng")
               .drop("zip_code_prefix"))
    return cust_geo, sel_geo


def build_orders_enriched(orders_silver, customers_silver, items_silver, payments_silver, reviews_silver):
    """R13: one row per order, aggregating items/payments and attaching the review."""
    c = (customers_silver
         .select("customer_id", "customer_unique_id", "customer_state", "customer_city",
                 F.col("has_geo").alias("customer_has_geo")))

    it = (items_silver.groupBy("order_id").agg(
        F.count("*").alias("n_items"),
        F.countDistinct("product_id").alias("n_products"),
        F.countDistinct("seller_id").alias("n_sellers"),
        F.round(F.sum("price"), 2).alias("items_total"),
        F.round(F.sum("freight_value"), 2).alias("freight_total")))

    pa = (payments_silver.groupBy("order_id").agg(
        F.count("*").alias("n_payments"),
        F.round(F.sum("payment_value"), 2).alias("payment_total"),
        F.max("payment_installments").alias("max_installments"),
        F.array_join(F.array_sort(F.collect_set("payment_type")), ",").alias("payment_types"),
        F.max("is_anomalous_payment").alias("has_anomalous_payment")))

    rv = reviews_silver.select("order_id", "review_score", "has_comment",
                                "review_creation_date", "review_answer_timestamp")

    return (orders_silver.join(c, "customer_id", "left")
            .join(it, "order_id", "left")
            .join(pa, "order_id", "left")
            .join(rv, "order_id", "left")
            .withColumn("has_payment", F.col("n_payments").isNotNull())
            .withColumn("has_review", F.col("review_score").isNotNull())
            .fillna({"n_items": 0, "n_products": 0, "n_sellers": 0, "items_total": 0.0,
                     "freight_total": 0.0, "n_payments": 0, "payment_total": 0.0}))


def run_silver(spark, bronze_dir: str = None, silver_dir: str = None):
    """Run the full Silver layer and write every table (Parquet, overwrite, no partitioning)."""
    bronze_dir = bronze_dir or config.BRONZE
    silver_dir = silver_dir or config.SILVER

    journal = []

    def consigner(regle, table, avant, apres, note=""):
        journal.append({"regle": regle, "table": table, "avant": avant, "apres": apres, "note": note})

    translation = silver_translation(spark, bronze_dir)
    products = silver_products(spark, translation, bronze_dir)
    translation.write.mode("overwrite").parquet(silver_dir + "category_translation")
    products.write.mode("overwrite").parquet(silver_dir + "products")
    consigner("R8", "category_translation", 71, translation.count())
    consigner("R9", "products", None, products.count())

    orders_silver, quarantine_orders = build_orders(spark, bronze_dir)
    orders_silver.cache()
    n_orders_silver, n_quarantine = orders_silver.count(), quarantine_orders.count()
    consigner("R5/R6/R7/R11/R14", "orders", n_orders_silver + n_quarantine, n_orders_silver)

    ids_silver = orders_silver.select("order_id")

    items_silver, items_quar = build_order_items(spark, bronze_dir, ids_silver)
    pay_silver, pay_quar = build_order_payments(spark, bronze_dir, ids_silver)
    reviews_silver, reviews_quar = build_order_reviews(spark, bronze_dir, ids_silver)
    consigner("R2/R3", "order_reviews", None, reviews_silver.count())
    consigner("R10", "order_payments", None, pay_silver.count())
    consigner("quarantaine", "order_items", None, items_quar.count())

    geo_silver = build_geolocation(spark, bronze_dir)
    consigner("R4", "geolocation", None, geo_silver.count())
    geo_silver.write.mode("overwrite").parquet(silver_dir + "geolocation")

    cust_geo, sel_geo = build_customers_sellers_geo(spark, bronze_dir, geo_silver)
    consigner("R12", "customers", None, cust_geo.count())
    consigner("R12", "sellers", None, sel_geo.count())

    # Write orders/customers/sellers/details once, with their final (geo-joined) content.
    orders_silver.write.mode("overwrite").parquet(silver_dir + "orders")
    quarantine_orders.write.mode("overwrite").parquet(silver_dir + "quarantine_orders")
    cust_geo.write.mode("overwrite").parquet(silver_dir + "customers")
    sel_geo.write.mode("overwrite").parquet(silver_dir + "sellers")
    items_silver.write.mode("overwrite").parquet(silver_dir + "order_items")
    items_quar.write.mode("overwrite").parquet(silver_dir + "quarantine_order_items")
    pay_silver.write.mode("overwrite").parquet(silver_dir + "order_payments")
    pay_quar.write.mode("overwrite").parquet(silver_dir + "quarantine_order_payments")
    reviews_silver.write.mode("overwrite").parquet(silver_dir + "order_reviews")
    reviews_quar.write.mode("overwrite").parquet(silver_dir + "quarantine_order_reviews")

    enriched = build_orders_enriched(orders_silver, cust_geo, items_silver, pay_silver, reviews_silver)
    enriched.write.mode("overwrite").parquet(silver_dir + "orders_enriched")

    jr = spark.createDataFrame(journal, ["regle", "table", "avant", "apres", "note"])
    jr.coalesce(1).write.mode("overwrite").json(silver_dir + "_journal")

    orders_silver.unpersist()
