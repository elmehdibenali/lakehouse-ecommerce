from pyspark.sql import Window
from pyspark.sql import functions as F


def build_dim_date(spark):
    return (spark.sql("SELECT explode(sequence(to_date('2016-09-01'), to_date('2018-12-31'), "
                       "interval 1 day)) AS date")
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
        .withColumn("in_analysis_window",
                    F.col("date").between(F.lit("2017-01-01").cast("date"), F.lit("2018-08-31").cast("date")))
        .select("date_key", "date", "year", "quarter", "month", "year_month",
                "day_of_week", "day_name", "is_weekend", "in_analysis_window"))


def build_dim_product(silver_products):
    return (silver_products
        .withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
        .withColumn("product_volume_cm3",
                    F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"))
        .select("product_id", F.col("product_category_name").alias("category_pt"),
                F.col("category_en"), "is_category_unknown",
                "product_name_length", "product_description_length", "product_photos_qty",
                "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
                "product_volume_cm3"))


def build_dim_seller(silver_sellers):
    return silver_sellers.select(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
        "seller_lat", "seller_lng", "has_geo")


def build_dim_customer(silver_customers, silver_orders):
    """Grain: one row per customer_unique_id, keeping the most recent order's address.

    Uses an INNER join to Silver orders (not LEFT): customers whose every order was
    quarantined in Silver are intentionally excluded (99 410 -> 96 067 rows).
    """
    o_min = silver_orders.select("order_id", "customer_id", "order_purchase_timestamp")
    cu_o = silver_customers.join(o_min, "customer_id", "inner")

    w = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").desc(), F.col("customer_id").desc())

    return (cu_o.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
        .select("customer_unique_id", "customer_zip_code_prefix", "customer_city",
                "customer_state", "customer_lat", "customer_lng", "has_geo"))
