"""Loads the example data into Oracle and gives the finders of a mapping that reads it, so that the shared specs run against Oracle as they run against DuckDB."""
import contextlib
import csv
import datetime
import decimal
import re

from datafinder import QueryRunnerBase
from datafinder_examples import example_path
from datafinder_examples_tests.finders import generated_finders
from datafinder_examples_tests.tables import TableData
from datafinder_oracle.oracle_engine import OracleConnect

_TYPES = {"INT": "NUMBER(10)", "VARCHAR": "VARCHAR2(4000)", "DOUBLE": "BINARY_DOUBLE", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP",
          "BOOLEAN": "NUMBER(1)", "VECTOR": "VARCHAR2(4000)", "DECIMAL": "NUMBER"}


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


def load_tables(connection, tables: list[TableData]) -> None:
    """Each table is made afresh in its schema (a user in Oracle), from the rows of its CSV (none, for a table with none)."""
    cursor = connection.cursor()
    for schema in sorted({t.name.rpartition(".")[0] for t in tables}):
        cursor.execute(f"""BEGIN EXECUTE IMMEDIATE 'DROP USER "{schema}" CASCADE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1918 THEN RAISE; END IF; END;""")
        cursor.execute(f'CREATE USER "{schema}" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS')
    for table in tables:
        name = table.name  # a table with no schema is in ``main``, which is a user here as well
        quoted = ".".join(f'"{part}"' for part in name.split("."))  # as the SQL names them: Oracle keeps the case of a quoted name
        cursor.execute(f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {quoted} PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;")
        columns = _split(table.columns)
        definition = ", ".join('"' + n + '" ' + (_TYPES["DECIMAL"] + t[len("DECIMAL"):] if t.startswith("DECIMAL") else _TYPES[t]) for n, t in columns)
        cursor.execute(f"CREATE TABLE {quoted} ({definition})")
        if table.csv is not None:
            with open(example_path(table.csv), newline="", encoding="utf-8") as file:
                reader = csv.reader(file)
                next(reader)
                rows = [[_value(cell, t) for cell, (_, t) in zip(row, columns)] for row in reader]
            cursor.executemany(f"INSERT INTO {quoted} VALUES ({', '.join(f':{i + 1}' for i in range(len(columns)))})", rows)
    connection.commit()


@contextlib.contextmanager
def finders_of(connect, mapping_file: str, tables: list[TableData], class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over Oracle with the tables loaded."""
    OracleConnect.configure(connect)
    QueryRunnerBase.clear()
    QueryRunnerBase.register(OracleConnect)
    with generated_finders(mapping_file, class_names) as found:
        connection = connect()
        load_tables(connection, tables)
        connection.close()
        yield found
