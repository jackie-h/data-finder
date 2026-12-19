"""Loads the example data into DuckDB and gives the finders of a mapping that reads it, so that the shared specs run against DuckDB as they run against the other engines."""
import contextlib

import duckdb

from datafinder import QueryRunnerBase
from datafinder_duckdb.duckdb_engine import DuckDbConnect
from datafinder_examples_tests.finders import generated_finders
from datafinder_examples_tests.suite_data import load_duckdb


def seed(suite: str) -> None:
    """Make the schemas and tables of the suite afresh in the database file the engine reads, and load each from its CSV."""
    connection = duckdb.connect("test.db")
    try:
        load_duckdb(connection, suite)
    finally:
        connection.close()


@contextlib.contextmanager
def finders_of(mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over DuckDB with the tables of the suite loaded."""
    QueryRunnerBase.clear()
    QueryRunnerBase.register(DuckDbConnect)
    with generated_finders(mapping_file, class_names) as found:
        seed(suite)
        yield found
