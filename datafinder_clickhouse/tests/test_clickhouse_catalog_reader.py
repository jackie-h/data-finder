"""The catalog reader of ClickHouse on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. On chDB, and (as the specs are) on a
server in a container: ``pytest -m clickhouse``."""
import pytest

from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
from datafinder_examples_tests.catalog_runner import reader_of, register


def _load(clickhouse, suite):
    return reader_of(ClickHouseEngine(clickhouse), "clickhouse", suite)


def _load_from_a_server(clickhouse_url, suite):
    return reader_of(clickhouse_url, "clickhouse", suite)  # the runtime makes the engine of the URL


register(globals(), "clickhouse", _load, fixture="clickhouse")
register(globals(), "clickhouse", _load_from_a_server, fixture="clickhouse_url", marks=(pytest.mark.clickhouse,), label="clickhouse_server")
