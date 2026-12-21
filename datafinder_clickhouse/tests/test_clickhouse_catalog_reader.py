"""The catalog reader of ClickHouse on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are."""
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
from datafinder_examples_tests.catalog_runner import reader_of, register


def _load(clickhouse, suite):
    return reader_of(ClickHouseEngine(clickhouse), "clickhouse", suite)


register(globals(), "clickhouse", _load, fixture="clickhouse")
