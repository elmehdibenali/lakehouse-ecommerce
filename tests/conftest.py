import os

import pytest

from lakehouse import config as lakehouse_config
from lakehouse.spark_session import get_spark


def pytest_collection_modifyitems(items):
    if os.path.isdir(lakehouse_config.RAW):
        return
    skip_data = pytest.mark.skip(reason=f"jeu de données absent sous {lakehouse_config.RAW} (DATA_DIR/raw)")
    for item in items:
        if "data" in item.keywords:
            item.add_marker(skip_data)


@pytest.fixture(scope="session")
def spark():
    s = get_spark("pytest")
    yield s
    s.stop()
