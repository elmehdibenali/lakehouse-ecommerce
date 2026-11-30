"""Export the 9 Gold KPI tables used by the Streamlit dashboard as UTF-8-sig CSV."""
import os

from . import config

TABLES = ["kpi_m1_pareto", "kpi_m1_mensuel", "kpi_m2_etat", "kpi_m2_region",
          "kpi_m3_statut", "kpi_m3_tranche", "kpi_m4_segment", "kpi_m4_reachat_cohorte",
          "kpi_m5_statut"]


def run_export(spark, gold_dir: str = None, exports_dir: str = None):
    gold_dir = gold_dir or config.GOLD
    exports_dir = exports_dir or config.EXPORTS
    os.makedirs(exports_dir, exist_ok=True)
    for nom in TABLES:
        pdf = spark.read.parquet(gold_dir + nom).toPandas()
        pdf.to_csv(exports_dir + nom + ".csv", index=False, encoding="utf-8-sig")
