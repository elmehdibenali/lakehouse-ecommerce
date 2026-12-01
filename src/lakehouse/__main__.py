"""CLI entrypoint: python -m lakehouse bronze|silver|gold|export|all|check"""
import argparse
import sys

from . import quality
from .bronze import run_bronze
from .export import run_export
from .gold import run_gold
from .silver import run_silver
from .spark_session import get_spark


def _run_and_report(checks) -> bool:
    print(quality.report(checks))
    return quality.checks_passed(checks)


def build_parser():
    parser = argparse.ArgumentParser(prog="lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    for name in ("bronze", "silver", "gold"):
        p = sub.add_parser(name)
        p.add_argument("--check", action="store_true",
                        help="exécute aussi les contrôles qualité de cette couche")

    sub.add_parser("export")
    sub.add_parser("all")

    p_check = sub.add_parser("check", help="contrôle les données déjà produites, sans relancer le pipeline")
    p_check.add_argument("target", nargs="?", default="all", choices=["bronze", "silver", "gold", "all"])

    return parser


def main():
    args = build_parser().parse_args()
    spark = get_spark(f"lakehouse-{args.command}")
    ok = True
    try:
        if args.command in ("bronze", "all"):
            run_bronze(spark)
            if getattr(args, "check", False):
                ok = _run_and_report(quality.check_bronze(spark)) and ok
        if args.command in ("silver", "all"):
            run_silver(spark)
            if getattr(args, "check", False):
                ok = _run_and_report(quality.check_silver(spark)) and ok
        if args.command in ("gold", "all"):
            reconciliation = run_gold(spark)
            print(reconciliation)
            if getattr(args, "check", False):
                ok = _run_and_report(quality.check_gold(spark)) and ok
        if args.command == "export":
            run_export(spark)
        if args.command == "check":
            checks = []
            if args.target in ("bronze", "all"):
                checks += quality.check_bronze(spark)
            if args.target in ("silver", "all"):
                checks += quality.check_silver(spark)
            if args.target in ("gold", "all"):
                checks += quality.check_gold(spark)
            ok = _run_and_report(checks)
    finally:
        spark.stop()

    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
