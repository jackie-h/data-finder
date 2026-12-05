"""The catalog reader of PostgreSQL on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. They run in the container, as the
specs do: ``pytest -m postgres``."""
import psycopg
import pytest

from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.catalog_runner import register
from datafinder_postgres.postgres_reader import PostgresCatalogReader


def _load(dsn, suite):
    with psycopg.connect(dsn, autocommit=True) as connection:
        for statement in engine_ddl.read("postgres", suite):
            connection.execute(statement.encode())
    return PostgresCatalogReader(dsn)


register(globals(), "postgres", _load, fixture="postgres_dsn", marks=(pytest.mark.postgres,))
