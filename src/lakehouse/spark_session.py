from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name: str = "lakehouse") -> SparkSession:
    """Build the SparkSession used everywhere in the pipeline.

    Delta Lake support is always registered (configure_spark_with_delta_pip sets the
    SQL extensions, the Delta catalog, and spark.jars.packages matching the installed
    delta-spark version) so the exact same code path runs in Docker, in CI, and in any
    notebook. This does not force any table to be written as Delta: only
    lakehouse.io.write_table(..., format="delta") does that, for dim_customer and
    fact_orders. Everything else keeps writing/reading plain Parquet through the same
    SparkSession.
    """
    builder = (SparkSession.builder.appName(app_name).master("local[*]")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(builder).getOrCreate()
