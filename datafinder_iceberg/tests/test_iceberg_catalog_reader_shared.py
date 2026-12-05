"""The catalog reader of Iceberg on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. Its tables are made from the columns of
each suite's ``schema.sql`` (``iceberg_harness``); what an Iceberg type must be for a type of the suites is written here by hand."""
import pytest
from pyiceberg.catalog.memory import InMemoryCatalog

from datafinder_examples_tests.catalog_runner import register
from datafinder_iceberg.iceberg_catalog_reader import IcebergCatalogReader
from iceberg_harness import create_tables, iceberg_type

# the type of the suites -> the Iceberg type, worked out from the Iceberg table spec (https://iceberg.apache.org/spec/#schemas-and-data-types)
ICEBERG_TYPES = {
    "INT": "int", "BIGINT": "long", "DOUBLE": "double", "DATE": "date", "TIMESTAMP": "timestamp", "VARCHAR": "string", "BOOLEAN": "boolean",
    "DECIMAL(18,2)": "decimal(18, 2)", "DECIMAL(10,4)": "decimal(10, 4)", "VECTOR(3)": "list<float>",
}


@pytest.mark.parametrize("suite_type,iceberg", ICEBERG_TYPES.items())
def test_a_type_of_the_suites_is_the_iceberg_type_of_the_table_spec(suite_type, iceberg):
    assert str(iceberg_type(suite_type)) == iceberg


def _load(_, suite):
    catalog = InMemoryCatalog("test")
    create_tables(catalog, suite)
    return IcebergCatalogReader(catalog)


register(globals(), "iceberg", _load)
