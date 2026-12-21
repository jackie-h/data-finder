"""The DDL of each engine: the statements that make the schemas and tables of a suite in the engine's own spelling.

A suite's ``schema.sql`` (in data-finder-specs) is written once, in the types every engine spells the same (INT, VARCHAR, DOUBLE, DECIMAL(p,s), DATE,
TIMESTAMP, BOOLEAN, VECTOR(n)). Each engine has the same statements as it needs them, in ``specs/<suite>/schema.sql`` of its project
(``datafinder_specs_sql/<engine>``, released as ``data-finder-specs-sql-<engine>``), so that whoever runs the specs on that engine, in any language, can create
the tables as it does. The file is the statements that the engine's driver is given, each as it is given, with a blank line between them and no terminator
added: ``DROP USER`` in Oracle is a block of PL/SQL, which has its own ``;``. The rows are not in it: each table's CSV is named by ``suite.json``.

This module writes them from the suite's ``schema.sql`` (``uv run datafinder_examples/tools/write_spec_files.py``, and a test fails when a file differs),
and the engines' tests read the files back and run them, so what is shipped is what is tested.
"""
from __future__ import annotations

import re
from pathlib import Path

from datafinder_examples import sql_specs_root
from datafinder_examples_tests import suite_data
from datafinder_examples_tests.spec_files import ENGINES, SUITES

SCHEMA = "schema.sql"

_VECTOR = re.compile(r"VECTOR\((\d+)\)", re.IGNORECASE)


def split_columns(columns: str) -> list[tuple[str, str]]:
    """The (name, type) of each column of a ``CREATE TABLE`` list, with the type as written (a type's size has a comma in it: ``DECIMAL(18,2)``)."""
    found = []
    for part in re.split(r",\s*(?![^()]*\))", columns):
        name, type_ = part.strip().split(None, 1)
        found.append((name, type_.strip()))
    return found


def _kind(type_: str) -> str:
    return re.sub(r"\(.*\)", "", type_).strip().upper()


def _size(type_: str) -> str:
    found = re.search(r"\(.*\)", type_)
    return found.group(0) if found else ""


def _schemas(suite: str) -> list[str]:
    return sorted({t.name.rpartition(".")[0] for t in suite_data.tables(suite)})


def _has_vector(suite: str) -> bool:
    return any(_kind(type_) == "VECTOR" for t in suite_data.tables(suite) for _, type_ in split_columns(t.columns))


def _quoted(name: str) -> str:
    """A name as the SQL of the engines writes it: each part in double quotes, so that the case is kept."""
    return ".".join(f'"{part}"' for part in name.split("."))


# --- DuckDB: the statements of the suite, with a vector as an array of floats ---
def _duckdb(suite: str) -> list[str]:
    return [_VECTOR.sub(r"FLOAT[\1]", statement) for statement in suite_data.statements(suite)]


# --- PostgreSQL: a quoted name keeps its case; a DOUBLE is a DOUBLE PRECISION; a vector is pgvector's ---
def _constraint(table, column: str) -> str:
    """What follows a column's type for the constraints of the suite: ``PRIMARY KEY``, or ``NOT NULL``, or nothing."""
    return " PRIMARY KEY" if column in table.primary_key else " NOT NULL" if column in table.not_null else ""


def _postgres(suite: str) -> list[str]:
    found = ["CREATE EXTENSION IF NOT EXISTS vector"] if _has_vector(suite) else []
    for schema in _schemas(suite):
        found += [f'DROP SCHEMA IF EXISTS "{schema}" CASCADE', f'CREATE SCHEMA "{schema}"']
    for table in suite_data.tables(suite):
        columns = ", ".join(f'"{name}" {"DOUBLE PRECISION" if _kind(type_) == "DOUBLE" else type_}{_constraint(table, name)}'
                            for name, type_ in split_columns(table.columns))
        found.append(f"CREATE TABLE {_quoted(table.name)} ({columns})")
    return found


# --- Oracle: a schema is a user; a quoted name keeps its case; no BOOLEAN, no empty string; a vector is its text ---
_ORACLE_TYPES = {"INT": "NUMBER(10)", "VARCHAR": "VARCHAR2(4000)", "DOUBLE": "BINARY_DOUBLE", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "BOOLEAN": "NUMBER(1)",
                 "VECTOR": "VARCHAR2(4000)"}


def oracle_type(type_: str) -> str:
    return "NUMBER" + _size(type_) if _kind(type_) == "DECIMAL" else _ORACLE_TYPES[_kind(type_)]


def _oracle(suite: str) -> list[str]:
    found = []
    for schema in _schemas(suite):
        found.append(f"""BEGIN EXECUTE IMMEDIATE 'DROP USER "{schema}" CASCADE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1918 THEN RAISE; END IF; END;""")
        found.append(f'CREATE USER "{schema}" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS')
    for table in suite_data.tables(suite):
        columns = ", ".join(f'"{name}" {oracle_type(type_)}{_constraint(table, name)}' for name, type_ in split_columns(table.columns))
        found.append(f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {_quoted(table.name)} PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;")
        found.append(f"CREATE TABLE {_quoted(table.name)} ({columns})")
    return found


# --- ClickHouse: a schema is a database; every column can hold a missing value, which ClickHouse has for a Nullable type only; a table is in memory ---
_CLICKHOUSE_TYPES = {"INT": "Int32", "VARCHAR": "String", "DOUBLE": "Float64", "DATE": "Date32", "TIMESTAMP": "DateTime64(6)", "BOOLEAN": "Bool"}


def clickhouse_type(type_: str, required: bool = False) -> str:
    """The ClickHouse type of a column type: ``Nullable`` unless the column is ``required`` (ClickHouse has no primary key in an in-memory table)."""
    if _kind(type_) == "VECTOR":
        return "Array(Float32)"  # an array cannot be Nullable
    base = f"Decimal{_size(type_)}" if _kind(type_) == "DECIMAL" else _CLICKHOUSE_TYPES[_kind(type_)]
    return base if required else f"Nullable({base})"


def _clickhouse(suite: str) -> list[str]:
    found = ["SET session_timezone = 'UTC'"]  # a timestamp has no zone in the specs
    for schema in _schemas(suite):
        found += [f'DROP DATABASE IF EXISTS "{schema}"', f'CREATE DATABASE "{schema}"']
    for table in suite_data.tables(suite):
        columns = ", ".join(f'"{name}" {clickhouse_type(type_, name in table.primary_key or name in table.not_null)}' for name, type_ in split_columns(table.columns))
        found.append(f"CREATE TABLE {_quoted(table.name)} ({columns}) ENGINE = Memory")
    return found


# --- Spark: has no primary key, and NOT NULL for a key; a VARCHAR is a STRING, a TIMESTAMP is a TIMESTAMP_NTZ and a vector is an array of floats; a table is Parquet ---
def spark_type(type_: str) -> str:
    if _kind(type_) == "VARCHAR":
        return "STRING"
    if _kind(type_) == "TIMESTAMP":  # no zone: Spark's TIMESTAMP is the one of the session's time zone
        return "TIMESTAMP_NTZ"
    return "ARRAY<FLOAT>" if _kind(type_) == "VECTOR" else type_


def _spark(suite: str) -> list[str]:
    found = []
    for schema in _schemas(suite):
        found.append(f"CREATE DATABASE IF NOT EXISTS {schema}")
    for table in suite_data.tables(suite):
        columns = ", ".join(f"{name} {spark_type(type_)}{' NOT NULL' if name in table.primary_key or name in table.not_null else ''}"
                            for name, type_ in split_columns(table.columns))
        found += [f"DROP TABLE IF EXISTS {table.name}", f"CREATE TABLE {table.name} ({columns}) USING parquet"]
    return found


_WRITERS = {"duckdb": _duckdb, "postgres": _postgres, "oracle": _oracle, "clickhouse": _clickhouse, "spark": _spark}


def statements(engine: str, suite: str) -> list[str]:
    """The statements that make the suite's schemas and tables in the engine."""
    return _WRITERS[engine](suite)


def text(engine: str, suite: str) -> str:
    return "\n\n".join(statements(engine, suite)) + "\n"


def path(engine: str, suite: str) -> Path:
    return sql_specs_root(engine) / "specs" / suite / SCHEMA


def read(engine: str, suite: str) -> list[str]:
    """The statements in the engine's ``schema.sql`` of the suite: what an engine's tests run to make its tables."""
    return [statement.strip() for statement in path(engine, suite).read_text(encoding="utf-8").split("\n\n") if statement.strip()]


def sync_all() -> dict[Path, str]:
    """Each engine's ``schema.sql`` of each suite, as it is written from the suite's own."""
    return {path(engine, suite.name): text(engine, suite.name) for engine in ENGINES for suite in SUITES}


def write_all() -> None:
    for file, content in sync_all().items():
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")
