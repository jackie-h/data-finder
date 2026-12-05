"""The catalog reader of ClickHouse on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are."""
from datafinder_clickhouse.clickhouse_reader import ClickHouseCatalogReader
from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.catalog_runner import register


def _load(clickhouse, suite):
    for statement in engine_ddl.read("clickhouse", suite):
        clickhouse.query(statement)
    return ClickHouseCatalogReader(clickhouse)


register(globals(), "clickhouse", _load, fixture="clickhouse")
