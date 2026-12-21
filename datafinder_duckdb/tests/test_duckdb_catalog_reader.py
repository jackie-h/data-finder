"""The catalog reader of DuckDB on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are."""
from datafinder_examples_tests.catalog_runner import reader_of, register


def _load(_, suite):
    return reader_of("duckdb://:memory:", "duckdb", suite)


register(globals(), "duckdb", _load)
