"""Loads the example data into ClickHouse (chDB, or a server) and gives the finders of a mapping that reads it, so that the shared specs run against ClickHouse as
they run against DuckDB."""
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


def load_suite(engine: ClickHouseEngine, suite: str) -> None:
    """Make each table of the suite afresh in its database (``main`` for a table with none, as in DuckDB) and load it from its CSV: chDB reads the file, and a
    server is sent it."""
    engine.execute_ddl(engine_ddl.read("clickhouse", suite))  # the timezone setting, and the databases and tables
    for table in tables(suite):
        quoted = ".".join(_quoted(part) for part in table.name.split("."))
        if table.csv is None:
            continue
        if engine.embedded:
            structure = ", ".join(f"{_quoted(n)} {t}" for n, t in _columns(table.columns))
            engine.session.query(f"INSERT INTO {quoted} SELECT * FROM file('{example_path(table.csv)}', 'CSVWithNames', '{structure}') SETTINGS input_format_csv_trim_whitespaces = 0")
        else:
            engine.client.raw_insert(quoted, insert_block=example_path(table.csv).read_bytes(), fmt="CSVWithNames", settings={"input_format_csv_trim_whitespaces": 0})


@contextlib.contextmanager
def finders_of(engine: ClickHouseEngine, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over ClickHouse with the tables of the suite loaded."""
    with generated_finders(mapping_file, class_names) as found:
        load_suite(engine, suite)
        with Session(MappingRuntime("clickhouse", mapping_name(mapping_file), engine)):
            yield found
