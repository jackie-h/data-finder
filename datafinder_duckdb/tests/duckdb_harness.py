"""Loads the example data into DuckDB and gives the finders of a mapping that reads it, so that the shared specs run against DuckDB as they run against the other engines."""
import contextlib

import duckdb

from datafinder import MappingRuntime, Session
from datafinder_duckdb.duckdb_engine import DuckDbEngine
from datafinder_examples_tests.finders import generated_finders, mapping_name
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
    """The finders ``class_names`` that the mapping generates, by name, over DuckDB with the tables of the suite loaded: a session whose one runtime serves the
    mapping on the database file the suite is loaded into runs their queries, and is closed with them."""
    with generated_finders(mapping_file, class_names) as found:
        seed(suite)
        with Session(MappingRuntime("duckdb", mapping_name(mapping_file), DuckDbEngine("test.db"))):
            yield found
