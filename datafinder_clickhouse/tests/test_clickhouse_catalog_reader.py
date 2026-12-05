"""The catalog reader of ClickHouse, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them. The tables are in memory
and have no primary key, but every column of them is ``Nullable``, as the checks say."""
import pytest

from datafinder_clickhouse.clickhouse_reader import ClickHouseCatalogReader
from datafinder_examples_tests import catalog_reader_checks as checks, engine_ddl


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(clickhouse, suite):
    for statement in engine_ddl.read("clickhouse", suite):
        clickhouse.query(statement)
    repository = ClickHouseCatalogReader(clickhouse).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "clickhouse")
    checks.check_mapping_refresh(repository, suite)
