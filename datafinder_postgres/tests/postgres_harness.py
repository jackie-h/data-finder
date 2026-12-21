"""Loads the example data into PostgreSQL and gives the finders of a mapping that reads it, so that the shared specs run against PostgreSQL as they run against DuckDB."""
import contextlib

from datafinder import MappingRuntime, Session
from datafinder_examples import example_path
from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.finders import generated_finders, mapping_name
from datafinder_examples_tests.suite_data import tables
from datafinder_postgres.postgres_engine import PostgresEngine


def load_suite(connection, suite: str) -> None:
    """Make each table of the suite afresh in its schema (``main`` for a table with none, as in DuckDB), with the statements of the engine's ``schema.sql``
    of the suite, and load it from its CSV."""
    with connection.cursor() as cursor:
        for statement in engine_ddl.read("postgres", suite):
            cursor.execute(statement)
        for table in tables(suite):
            quoted = ".".join(f'"{part}"' for part in table.name.split("."))
            if table.csv is not None:
                with open(example_path(table.csv), encoding="utf-8") as file, cursor.copy(f"COPY {quoted} FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
                    for line in file:
                        copy.write(line)
    connection.commit()


@contextlib.contextmanager
def finders_of(connect, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over PostgreSQL with the tables of the suite loaded."""
    with generated_finders(mapping_file, class_names) as found:
        connection = connect()
        load_suite(connection, suite)
        connection.close()
        with Session(MappingRuntime("postgres", mapping_name(mapping_file), PostgresEngine(connect))):
            yield found
