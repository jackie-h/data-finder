"""Loads the example data into ClickHouse (chDB) and gives the finders of a mapping that reads it, so that the shared specs run against ClickHouse as they run against DuckDB."""
import contextlib
import re

from datafinder import QueryRunnerBase
from datafinder_examples import example_path
from datafinder_examples_tests.finders import generated_finders
from datafinder_examples_tests.suite_data import tables
from datafinder_clickhouse.clickhouse_engine import ClickHouseConnect, _quoted

# Every column can hold a missing value, which ClickHouse has only for a Nullable type
_TYPES = {"INT": "Int32", "VARCHAR": "String", "DOUBLE": "Float64", "DATE": "Date32", "TIMESTAMP": "DateTime64(6)", "BOOLEAN": "Bool"}


def _columns(columns: str) -> list[tuple[str, str]]:
    """The (name, ClickHouse type) of each column of a ``CREATE TABLE`` list."""
    found = []
    for part in re.split(r",\s*(?![^()]*\))", columns):
        name, type_ = part.strip().split(None, 1)
        vector = re.fullmatch(r"VECTOR\(\d+\)", type_.strip(), flags=re.IGNORECASE)
        decimal = re.fullmatch(r"DECIMAL(\(\d+,\s*\d+\))", type_.strip(), flags=re.IGNORECASE)
        found.append((name, "Array(Float32)" if vector else f"Nullable(Decimal{decimal.group(1)})" if decimal else f"Nullable({_TYPES[type_.strip().upper()]})"))
    return found


def load_suite(session, suite: str) -> None:
    """Make each table of the suite afresh in its database (``main`` for a table with none, as in DuckDB) and load it from its CSV."""
    session.query("SET session_timezone = 'UTC'")  # a timestamp has no zone in the specs
    found = tables(suite)
    for database in sorted({t.name.rpartition(".")[0] for t in found}):
        session.query(f"DROP DATABASE IF EXISTS {_quoted(database)}")
        session.query(f"CREATE DATABASE {_quoted(database)}")
    for table in found:
        quoted = ".".join(_quoted(part) for part in table.name.split("."))
        columns = _columns(table.columns)
        session.query(f"CREATE TABLE {quoted} ({', '.join(f'{_quoted(n)} {t}' for n, t in columns)}) ENGINE = Memory")
        if table.csv is not None:
            structure = ", ".join(f"{_quoted(n)} {t}" for n, t in columns)
            session.query(f"INSERT INTO {quoted} SELECT * FROM file('{example_path(table.csv)}', 'CSVWithNames', '{structure}') SETTINGS input_format_csv_trim_whitespaces = 0")


@contextlib.contextmanager
def finders_of(session, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over ClickHouse with the tables of the suite loaded."""
    ClickHouseConnect.configure(session)
    QueryRunnerBase.clear()
    QueryRunnerBase.register(ClickHouseConnect)
    with generated_finders(mapping_file, class_names) as found:
        load_suite(session, suite)
        yield found
