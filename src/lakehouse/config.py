"""Data directory layout, driven by the DATA_DIR environment variable."""
import os

DATA_DIR = os.environ.get("DATA_DIR", "/home/work/data")


def _sub(name: str) -> str:
    return f"{DATA_DIR}/{name}/"


RAW = _sub("raw")
BRONZE = _sub("bronze")
SILVER = _sub("silver")
GOLD = _sub("gold")
EXPORTS = _sub("exports")
