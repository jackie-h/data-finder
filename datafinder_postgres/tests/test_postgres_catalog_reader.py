"""The catalog reader of PostgreSQL, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them."""
import pytest

from datafinder_examples_tests import catalog_reader_checks as checks, engine_ddl
from datafinder_postgres.postgres_reader import PostgresCatalogReader

pytestmark = pytest.mark.postgres  # not run by default: ``pytest -m postgres``


@pytest.fixture
def connection(postgres_dsn):
    import psycopg
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        yield connection


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(connection, suite):
    for statement in engine_ddl.read("postgres", suite):
        connection.execute(statement.encode())
    repository = PostgresCatalogReader(connection).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "postgres")
    checks.check_mapping_refresh(repository, suite)


def test_reads_a_primary_key(connection):
    connection.execute('DROP SCHEMA IF EXISTS "keyed_schema" CASCADE')
    connection.execute('CREATE SCHEMA "keyed_schema"')
    connection.execute('CREATE TABLE "keyed_schema"."keyed" ("ID" INT PRIMARY KEY, "NAME" VARCHAR)')
    checks.check_keyed(PostgresCatalogReader(connection).read(include_schemas=["keyed_schema"]), "keyed_schema", "keyed")
