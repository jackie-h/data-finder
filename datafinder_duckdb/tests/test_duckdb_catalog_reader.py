"""The catalog reader of DuckDB, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them."""
import duckdb
import pytest

from datafinder_duckdb.duckdb_reader import DuckDBCatalogReader
from datafinder_examples_tests import catalog_reader_checks as checks, engine_ddl


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(suite):
    connection = duckdb.connect()
    for statement in engine_ddl.read("duckdb", suite):
        connection.execute(statement)
    repository = DuckDBCatalogReader(connection).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "duckdb")
    checks.check_mapping_refresh(repository, suite)


def test_reads_a_primary_key():
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA main2")
    connection.execute("CREATE TABLE main2.keyed (ID INT PRIMARY KEY, NAME VARCHAR)")
    checks.check_keyed(DuckDBCatalogReader(connection).read(), "main2", "keyed")
