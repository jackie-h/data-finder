"""Loads the example data into PostgreSQL and gives the finders of a mapping that reads it, so that the shared specs run against PostgreSQL as they run against DuckDB."""
import contextlib
import re

from datafinder import QueryRunnerBase
from datafinder_examples import example_path
from datafinder_examples_tests.finders import generated_finders
from datafinder_examples_tests.suite_data import tables
from datafinder_postgres.postgres_engine import PostgresConnect


_TYPES = {"DOUBLE": "DOUBLE PRECISION"}  # the one type the schemas spell as DuckDB does; the others (INT, VARCHAR, DATE, TIMESTAMP, BOOLEAN, VECTOR(n)) are PostgreSQL's too


def _columns(columns: str) -> list[str]:
    """The columns of a ``CREATE TABLE`` list, each name quoted as the SQL names it (PostgreSQL keeps the case of a quoted name)."""
    found = []
    for part in re.split(r",\s*(?![^()]*\))", columns):
        name, type_ = part.strip().split(None, 1)
        found.append(f'"{name}" {_TYPES.get(type_.strip().upper(), type_.strip())}')
    return found


def load_suite(connection, suite: str) -> None:
    """Make each table of the suite afresh in its schema (``main`` for a table with none, as in DuckDB) and load it from its CSV."""
    found = tables(suite)
    with connection.cursor() as cursor:
        cursor.execute("CREATE EXTENSION IF NOT EXISTS vector")
        for schema in sorted({t.name.rpartition(".")[0] for t in found}):
            cursor.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            cursor.execute(f'CREATE SCHEMA "{schema}"')
        for table in found:
            quoted = ".".join(f'"{part}"' for part in table.name.split("."))
            cursor.execute(f"CREATE TABLE {quoted} ({', '.join(_columns(table.columns))})")
            if table.csv is not None:
                with open(example_path(table.csv), encoding="utf-8") as file, cursor.copy(f"COPY {quoted} FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
                    for line in file:
                        copy.write(line)
    connection.commit()


@contextlib.contextmanager
def finders_of(connect, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over PostgreSQL with the tables of the suite loaded."""
    PostgresConnect.configure(connect)
    QueryRunnerBase.clear()
    QueryRunnerBase.register(PostgresConnect)
    with generated_finders(mapping_file, class_names) as found:
        connection = connect()
        load_suite(connection, suite)
        connection.close()
        yield found
