"""Loads the example data into Oracle and gives the finders of a mapping that reads it, so that the shared specs run against Oracle as they run against DuckDB."""
import contextlib
import csv
import datetime
import decimal
import re

import oracledb

from datafinder import MappingRuntime, Session
from datafinder_examples import example_path
from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.finders import generated_finders, mapping_name
from datafinder_examples_tests import suite_data
from datafinder_oracle.oracle_engine import OracleEngine

def _split(columns: str) -> list[tuple[str, str]]:
    """The (name, type) of each column of a ``CREATE TABLE`` list, the type without its size (a DECIMAL keeps its precision and scale, as NUMBER(p,s))."""
    found = []
    for part in re.split(r",\s*(?![^()]*\))", columns):
        name, type_ = part.strip().split(None, 1)
        kind = re.sub(r"\(.*\)", "", type_).strip().upper()
        size = re.search(r"\(.*\)", type_)
        found.append((name, kind + size.group(0) if kind == "DECIMAL" and size else kind))
    return found


def _value(text: str, type_: str):
    if text == "":
        return None  # Oracle has no empty string: it is NULL
    if type_ == "INT":
        return int(text)
    if type_ == "DOUBLE":
        return float(text)
    if type_.startswith("DECIMAL"):
        return decimal.Decimal(text)
    if type_ == "DATE":
        return datetime.datetime.combine(datetime.date.fromisoformat(text), datetime.time())
    if type_ == "TIMESTAMP":
        return datetime.datetime.fromisoformat(text)
    if type_ == "BOOLEAN":
        return 1 if text.lower() in ("true", "1") else 0
    return text


def load_tables(connection, suite: str) -> None:
    """Each table is made afresh in its schema (a user in Oracle) with the statements of the engine's ``schema.sql`` of the suite, and loaded from the rows of
    its CSV (none, for a table with none)."""
    cursor = connection.cursor()
    for statement in engine_ddl.read("oracle", suite):
        cursor.execute(statement)
    for table in suite_data.tables(suite):
        quoted = ".".join(f'"{part}"' for part in table.name.split("."))  # a table with no schema is in ``main``, which is a user here as well
        columns = _split(table.columns)
        if table.csv is not None:
            with open(example_path(table.csv), newline="", encoding="utf-8") as file:
                reader = csv.reader(file)
                next(reader)
                rows = [[_value(cell, t) for cell, (_, t) in zip(row, columns)] for row in reader]
            # a datetime is bound as a DATE, which has no fraction of a second, unless the column is said to be a TIMESTAMP
            cursor.setinputsizes(*[oracledb.DB_TYPE_TIMESTAMP if t == "TIMESTAMP" else None for _, t in columns])
            cursor.executemany(f"INSERT INTO {quoted} VALUES ({', '.join(f':{i + 1}' for i in range(len(columns)))})", rows)
    connection.commit()


@contextlib.contextmanager
def finders_of(connect, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over Oracle with the tables of the suite loaded."""
    with generated_finders(mapping_file, class_names) as found:
        connection = connect()
        load_tables(connection, suite)
        connection.close()
        with Session(MappingRuntime("oracle", mapping_name(mapping_file), OracleEngine(connect))):
            yield found
