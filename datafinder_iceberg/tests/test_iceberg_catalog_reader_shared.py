"""The catalog reader of Iceberg, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them. Its tables are made from the
columns of each suite's ``schema.sql`` (``iceberg_harness``); what an Iceberg type must be for a type of the suites is written here by hand."""
import pytest
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField

from datafinder_examples_tests import catalog_reader_checks as checks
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


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(suite):
    catalog = InMemoryCatalog("test")
    create_tables(catalog, suite)
    repository = IcebergCatalogReader(catalog).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "iceberg")
    checks.check_mapping_refresh(repository, suite)


def test_reads_a_primary_key():
    catalog = InMemoryCatalog("test")
    catalog.create_namespace("keyed_schema")
    catalog.create_table("keyed_schema.keyed", schema=Schema(
        NestedField(1, "ID", iceberg_type("INT"), required=True), NestedField(2, "NAME", iceberg_type("VARCHAR"), required=False), identifier_field_ids=[1]))
    checks.check_keyed(IcebergCatalogReader(catalog).read(), "keyed_schema", "keyed")
