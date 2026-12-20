"""Loads the example data into ClickHouse (chDB) and gives the finders of a mapping that reads it, so that the shared specs run against ClickHouse as they run against DuckDB."""
import contextlib

from datafinder import MappingRuntime, Session
from datafinder_examples import example_path
from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.finders import generated_finders, mapping_name
from datafinder_examples_tests.suite_data import tables
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine, _quoted

def _columns(columns: str) -> list[tuple[str, str]]:
    """The (name, ClickHouse type) of each column of a ``CREATE TABLE`` list."""
    return [(name, engine_ddl.clickhouse_type(type_)) for name, type_ in engine_ddl.split_columns(columns)]


def load_suite(session, suite: str) -> None:
    """Make each table of the suite afresh in its database (``main`` for a table with none, as in DuckDB) and load it from its CSV."""
    for statement in engine_ddl.read("clickhouse", suite):  # the timezone setting, and the databases and tables
        session.query(statement)
    for table in tables(suite):
        quoted = ".".join(_quoted(part) for part in table.name.split("."))
        columns = _columns(table.columns)
        if table.csv is not None:
            structure = ", ".join(f"{_quoted(n)} {t}" for n, t in columns)
            session.query(f"INSERT INTO {quoted} SELECT * FROM file('{example_path(table.csv)}', 'CSVWithNames', '{structure}') SETTINGS input_format_csv_trim_whitespaces = 0")


@contextlib.contextmanager
def finders_of(session, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over ClickHouse with the tables of the suite loaded."""
    with generated_finders(mapping_file, class_names) as found:
        load_suite(session, suite)
        with Session(MappingRuntime("clickhouse", mapping_name(mapping_file), ClickHouseEngine(session))):
            yield found
