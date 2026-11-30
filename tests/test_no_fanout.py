from lakehouse.gold.facts import build_fact_order_items


def test_fact_order_items_join_does_not_multiply_rows(spark):
    """order_items joined to a 1-row-per-order header must keep the item grain:
    one order with several items must not be duplicated by the order-level columns.
    """
    items = spark.createDataFrame([
        ("A", 1, "p1", "s1", "2018-01-05T00:00:00", 10.0, 1.0),
        ("A", 2, "p2", "s1", "2018-01-05T00:00:00", 20.0, 1.0),
        ("B", 1, "p1", "s2", "2018-01-06T00:00:00", 5.0, 1.0),
    ], ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"])

    enriched = spark.createDataFrame([
        ("A", "cA", "SP", "delivered", True, True, "2018-01-01T00:00:00"),
        ("B", "cB", "RJ", "delivered", True, True, "2018-01-02T00:00:00"),
    ], ["order_id", "customer_unique_id", "customer_state", "order_status",
        "is_sale", "in_analysis_window", "order_purchase_timestamp"])
    enriched = enriched.withColumn("order_purchase_timestamp",
                                    enriched["order_purchase_timestamp"].cast("timestamp"))

    out = build_fact_order_items(items, enriched)

    assert out.count() == 3  # not 4: order A's 2 items each joined once, not duplicated
    assert out.filter("order_id = 'A'").count() == 2
    assert out.filter("order_id = 'B'").count() == 1
    assert out.agg({"price": "sum"}).first()[0] == 35.0
