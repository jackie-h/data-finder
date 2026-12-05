"""Reads the tables of a database or a catalog into a ``DataStore``, to refresh a mapping from it (``mapping_markdown.refresh``).

Every backend has a reader that gives the same thing: schemas of tables of columns, each column with a type in the one vocabulary the specs use
(``INT``, ``BIGINT``, ``VARCHAR``, ``DOUBLE``, ``DECIMAL(p,s)``, ``DATE``, ``TIMESTAMP``, ``BOOLEAN``, ``VECTOR(n)``), whether it can be missing and
whether it is part of the primary key. The SQL databases (DuckDB, PostgreSQL, Oracle, Spark, ClickHouse) share ``SqlCatalogReader``, which a backend gives
its rows of columns and of keys; Iceberg has its own reader, which reads a catalog and not a connection.
"""
from __future__ import annotations

import fnmatch
import logging
import re
from collections.abc import Iterable
from typing import NamedTuple, Protocol

from model.relational import Column, DataStore, Database, Schema, Table

_log = logging.getLogger(__name__)


class CatalogReader(Protocol):
    """Anything that reads the schemas and tables of a backend."""

    def read(self, include_schemas: list[str] | None = None, exclude_schemas: list[str] | None = None,
             fail_on_error: bool = True) -> DataStore: ...


class ColumnRow(NamedTuple):
    """A column as a backend reports it: the type as the backend spells it (the reader normalises it)."""
    schema: str
    table: str
    column: str
    type: str
    nullable: bool = True


def schema_included(name: str, include: list[str] | None, exclude: list[str] | None) -> bool:
    """Whether a schema is read: it matches one of the ``include`` globs (all, if there are none) and none of the ``exclude`` ones."""
    if include and not any(fnmatch.fnmatch(name, pattern) for pattern in include):
        return False
    return not any(fnmatch.fnmatch(name, pattern) for pattern in exclude or [])


_SIZE = re.compile(r"\(\s*(\d+)\s*(?:,\s*(\d+))?\s*\)")

# the names backends give a type, in lower case without its size, and the type in the vocabulary of the specs
_TYPES = {
    "int": "INT", "integer": "INT", "int4": "INT", "int32": "INT", "mediumint": "INT", "smallint": "INT", "int2": "INT", "int16": "INT", "tinyint": "INT",
    "bigint": "BIGINT", "int64": "BIGINT", "long": "BIGINT",
    "float": "FLOAT", "float4": "FLOAT", "real": "FLOAT", "float32": "FLOAT",
    "double": "DOUBLE", "float8": "DOUBLE", "float64": "DOUBLE", "double precision": "DOUBLE", "binary_double": "DOUBLE", "binary_float": "FLOAT",
    "varchar": "VARCHAR", "character varying": "VARCHAR", "varchar2": "VARCHAR", "nvarchar2": "VARCHAR", "string": "VARCHAR", "text": "VARCHAR", "char": "VARCHAR",
    "character": "VARCHAR", "bpchar": "VARCHAR", "uuid": "VARCHAR",
    "date": "DATE", "date32": "DATE",
    "timestamp": "TIMESTAMP", "timestamp_ntz": "TIMESTAMP", "timestamp without time zone": "TIMESTAMP", "datetime": "TIMESTAMP", "datetime64": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMP", "timestamptz": "TIMESTAMP", "timestamp_ltz": "TIMESTAMP", "timestamp_s": "TIMESTAMP", "timestamp_ms": "TIMESTAMP",
    "timestamp_ns": "TIMESTAMP", "timestamp with local time zone": "TIMESTAMP",
    "time": "TIME", "time without time zone": "TIME",
    "boolean": "BOOLEAN", "bool": "BOOLEAN",
    "binary": "BINARY", "varbinary": "BINARY", "blob": "BINARY", "bytea": "BINARY", "raw": "BINARY",
    "decimal": "DECIMAL", "numeric": "DECIMAL", "dec": "DECIMAL",
}


def normalise_type(raw: str) -> str:
    """A type as a backend spells it, as the specs spell it: ``character varying`` and ``Nullable(String)`` are ``VARCHAR``, ``numeric(18,2)`` is ``DECIMAL(18,2)``,
    an array of floats is ``VECTOR(n)`` when its size is known and ``FLOAT[]`` when it is not. A type that is not known is its own name, in upper case."""
    text = raw.strip()
    nullable = re.fullmatch(r"(?i)nullable\((.*)\)", text)
    if nullable:
        return normalise_type(nullable.group(1))
    for pattern in (r"(?i)array\((?:float32|float64|float)\)", r"(?i)array<(?:float|double)>", r"(?i)(?:float|double)\[\]", r"(?i)(?:float|real|double precision)\[\]"):
        if re.fullmatch(pattern, text):
            return "FLOAT[]"
    sized = re.fullmatch(r"(?i)(?:float|real|double)\[(\d+)\]", text) or re.fullmatch(r"(?i)vector\((\d+)\)", text)
    if sized:
        return f"VECTOR({sized.group(1)})"
    size = _SIZE.search(text)
    kind = _SIZE.sub("", text).strip().lower()
    found = _TYPES.get(kind)
    if found is None:
        return raw.strip().upper()
    if found == "DECIMAL":
        return f"DECIMAL({size.group(1)},{size.group(2) or 0})" if size else "DECIMAL"
    return found


class SqlCatalogReader:
    """Reads a SQL database: a backend says what its columns are (``columns``) and which of them are its keys (``primary_keys``), and this reads them into a Database.

    A schema that holds only the backend's own tables is left out (``system_schemas``).
    """
    system_schemas: frozenset[str] = frozenset()

    def __init__(self, name: str, location: str | None = None):
        self.name = name
        self.location = location

    # --- what a backend gives ---
    def columns(self) -> Iterable[ColumnRow]:
        """Each column of each table, in the order of the table's columns and then of its schema's tables."""
        raise NotImplementedError

    def primary_keys(self) -> set[tuple[str, str, str]]:
        """The (schema, table, column) of each column that is part of a primary key; none for a backend that has no keys."""
        return set()

    def normalise(self, raw: str) -> str:
        """The type in the specs' vocabulary: a backend whose spelling of a type is not the usual one (Oracle's ``NUMBER``) overrides it."""
        return normalise_type(raw)

    # --- the reading ---
    def read(self, include_schemas: list[str] | None = None, exclude_schemas: list[str] | None = None, fail_on_error: bool = True) -> Database:
        repo = Database(self.name, self.location)
        keys = self.primary_keys()
        schemas: dict[str, Schema] = {}
        tables: dict[tuple[str, str], Table] = {}
        for row in self.columns():
            if row.schema in self.system_schemas or not schema_included(row.schema, include_schemas, exclude_schemas):
                continue
            try:
                type_ = self.normalise(row.type)
            except Exception as error:
                if fail_on_error:
                    raise
                _log.warning("Skipping column %s.%s.%s: %s", row.schema, row.table, row.column, error)
                continue
            if row.schema not in schemas:
                schemas[row.schema] = Schema(row.schema, repo)
            table = tables.get((row.schema, row.table))
            if table is None:
                table = tables[(row.schema, row.table)] = Table(row.table, (), schemas[row.schema])
            is_key = (row.schema, row.table, row.column) in keys
            table.add_column(row.column, type_, primary_key=is_key, nullable=row.nullable)
        return repo
