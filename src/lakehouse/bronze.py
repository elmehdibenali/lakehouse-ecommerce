"""Bronze layer: a faithful copy of the 9 raw Olist CSVs, with ingestion metadata only."""
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from . import config

COLUMNS = {
    "customers": ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                  "customer_city", "customer_state"],
    "geolocation": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
                     "geolocation_city", "geolocation_state"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id",
                     "shipping_limit_date", "price", "freight_value"],
    "order_payments": ["order_id", "payment_sequential", "payment_type",
                        "payment_installments", "payment_value"],
    "order_reviews": ["review_id", "order_id", "review_score", "review_comment_title",
                       "review_comment_message", "review_creation_date",
                       "review_answer_timestamp"],
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
               "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "products": ["product_id", "product_category_name", "product_name_lenght",
                 "product_description_lenght", "product_photos_qty", "product_weight_g",
                 "product_length_cm", "product_height_cm", "product_width_cm"],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "category_translation": ["product_category_name", "product_category_name_english"],
}

FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

SCHEMAS = {
    nom: StructType([StructField(c, StringType(), True) for c in cols])
    for nom, cols in COLUMNS.items()
}

# Reference row counts from the Test A / raw-file audit (docs/schema.md), used both
# to validate ingestion and, in quality.py, as the Bronze data-quality reference.
ATTENDU = {
    "customers": 99441, "geolocation": 1000163, "order_items": 112650,
    "order_payments": 103886, "order_reviews": 99224, "orders": 99441,
    "products": 32951, "sellers": 3095, "category_translation": 71,
}


def lire_csv(spark, nom: str, raw_dir: str = None):
    """Read a raw CSV with its explicit all-string schema, with no transformation."""
    raw_dir = raw_dir or config.RAW
    lecteur = spark.read.schema(SCHEMAS[nom]).option("header", True)
    if nom == "order_reviews":
        lecteur = lecteur.option("multiLine", True).option("quote", '"').option("escape", '"')
    return lecteur.csv(raw_dir + FILES[nom])


def ingerer(spark, nom: str, batch_id: str, raw_dir: str = None, bronze_dir: str = None):
    """Read a CSV, add ingestion metadata, write it to Bronze as Parquet."""
    bronze_dir = bronze_dir or config.BRONZE
    df = (lire_csv(spark, nom, raw_dir)
          .withColumn("ingestion_ts", F.current_timestamp())
          .withColumn("source_file", F.lit(FILES[nom]))
          .withColumn("batch_id", F.lit(batch_id)))
    df.write.mode("overwrite").parquet(bronze_dir + nom)
    return nom


def run_bronze(spark, raw_dir: str = None, bronze_dir: str = None):
    """Ingest all 9 Olist CSVs into Bronze (Parquet, overwrite, no partitioning)."""
    batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    for nom in FILES:
        ingerer(spark, nom, batch_id, raw_dir, bronze_dir)
