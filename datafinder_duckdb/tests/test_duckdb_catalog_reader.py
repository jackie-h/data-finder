"""The catalog reader of DuckDB on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are."""
import duckdb

from datafinder_duckdb.duckdb_reader import DuckDBCatalogReader
from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.catalog_runner import register


def _load(_, suite):
    connection = duckdb.connect()
    for statement in engine_ddl.read("duckdb", suite):
        connection.execute(statement)
    return DuckDBCatalogReader(connection)


register(globals(), "duckdb", _load)
