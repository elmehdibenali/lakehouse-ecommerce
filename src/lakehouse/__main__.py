"""CLI entrypoint: python -m lakehouse bronze|silver|gold|export|all"""
import argparse

from .bronze import run_bronze
from .export import run_export
from .gold import run_gold
from .silver import run_silver
from .spark_session import get_spark


def main():
    parser = argparse.ArgumentParser(prog="lakehouse")
    parser.add_argument("stage", choices=["bronze", "silver", "gold", "export", "all"])
    args = parser.parse_args()

    spark = get_spark(f"lakehouse-{args.stage}")
    try:
        if args.stage in ("bronze", "all"):
            run_bronze(spark)
        if args.stage in ("silver", "all"):
            run_silver(spark)
        if args.stage in ("gold", "all"):
            reconciliation = run_gold(spark)
            print(reconciliation)
        if args.stage == "export":
            run_export(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
