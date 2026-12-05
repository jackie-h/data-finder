"""The catalog reader of Oracle, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them. Oracle has one number type, so an
INT and a BOOLEAN read back as the numbers they are stored as (``READS_BACK_AS``)."""
import pytest

from datafinder_examples_tests import catalog_reader_checks as checks, engine_ddl
from datafinder_oracle.oracle_reader import OracleCatalogReader

pytestmark = pytest.mark.oracle  # not run by default: ``pytest -m oracle``


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(oracle, suite):
    connection = oracle()
    try:
        cursor = connection.cursor()
        for statement in engine_ddl.read("oracle", suite):
            cursor.execute(statement)
    finally:
        connection.close()
    repository = OracleCatalogReader(oracle).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "oracle")
    checks.check_mapping_refresh(repository, suite)


def test_reads_a_primary_key(oracle):
    connection = oracle()
    try:
        cursor = connection.cursor()
        cursor.execute("BEGIN EXECUTE IMMEDIATE 'DROP USER \"keyed_schema\" CASCADE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1918 THEN RAISE; END IF; END;")
        cursor.execute('CREATE USER "keyed_schema" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS')
        cursor.execute('CREATE TABLE "keyed_schema"."keyed" ("ID" NUMBER(10) PRIMARY KEY, "NAME" VARCHAR2(4000))')
    finally:
        connection.close()
    checks.check_keyed(OracleCatalogReader(oracle).read(include_schemas=["keyed_schema"]), "keyed_schema", "keyed")
