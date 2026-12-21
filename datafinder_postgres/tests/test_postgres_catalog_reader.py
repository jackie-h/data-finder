"""The catalog reader of PostgreSQL on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. They run in the container, as the
specs do: ``pytest -m postgres``."""
import pytest

from datafinder_examples_tests.catalog_runner import reader_of, register
from datafinder_postgres.postgres_engine import PostgresEngine


def _load(dsn, suite):
    return reader_of(PostgresEngine(dsn), "postgres", suite)  # the fixture's DSN is the keywords of psycopg, which the engine passes to it as it does a URL


register(globals(), "postgres", _load, fixture="postgres_dsn", marks=(pytest.mark.postgres,))
