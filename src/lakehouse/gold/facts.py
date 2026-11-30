from pyspark.sql import functions as F


def build_fact_order_items(silver_order_items, orders_enriched):
    """Grain: one row per order line. Joined to a 1-row-per-order header, so no fan-out."""
    order_date_key = F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int")

    entete = (orders_enriched.select(
        "order_id", "customer_unique_id", "customer_state", "order_status",
        "is_sale", "in_analysis_window", order_date_key.alias("order_date_key")))

    return (silver_order_items.select(
                "order_id", "order_item_id", "product_id", "seller_id",
                "shipping_limit_date", "price", "freight_value")
            .join(entete, "order_id", "inner"))


def build_fact_orders(orders_enriched):
    """Grain: one row per order. Passthrough of orders_enriched minus customer/review PII/meta."""
    order_date_key = F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int")
    a_retirer = ["customer_id", "customer_city", "customer_has_geo",
                 "review_creation_date", "review_answer_timestamp",
                 "ingestion_ts", "source_file", "batch_id"]
    return orders_enriched.withColumn("order_date_key", order_date_key).drop(*a_retirer)
