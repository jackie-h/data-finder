"""The mapping that a backend's catalog reader (``mapping_markdown.catalog_reader``) must give for the tables of a suite, as a draft mapping markdown.

A suite's ``schema.sql`` is the master of its tables. Each engine's project has ``specs/<suite>/schema.md``: the draft mapping (``draft_from_repository``) of the
suite's tables as a reader of that engine reads them back after the engine's DDL (``engine_ddl``) made them. ``write_spec_files.py`` writes the files, from
``schema.sql`` and the rules below, never from what a reader returned; each engine's test makes the suite's tables, reads them with its reader, writes the draft
mapping from what it read and compares it with the file. (Iceberg has no DDL and no project of its own: its expected draft is made by ``text`` and not kept.)

A backend that cannot hold a type as the suite wrote it reads it back as another one, and some keep less: Oracle has no INT or BOOLEAN (a NUMBER(10) and a NUMBER(1))
and keeps a vector as text; Spark, ClickHouse and Iceberg keep a vector as an array of floats with no size; Spark and ClickHouse have no primary key; Spark has the
names of its databases and tables in lower case. Those rules are the tables ``READS_BACK_AS``, ``HAS_NO_PRIMARY_KEY`` and ``LOWER_CASE_NAMES``, each with its reason.
"""
from __future__ import annotations

import re
from pathlib import Path

from datafinder_examples import sql_specs_root
from datafinder_examples_tests import engine_ddl, suite_data
from datafinder_examples_tests.spec_files import ENGINES, SUITES
from mapping_markdown.markdown_mapping import draft_from_repository
from model.relational import Column, DataCatalog, DataStore, Database, Schema, Table

FILE = "schema.md"
SUITE_NAMES = [suite.name for suite in SUITES]
BACKENDS = (*ENGINES, "iceberg")

# the type as the suite writes it (without its size) -> the type the reader gives; the reason is the comment
READS_BACK_AS: dict[str, dict[str, str]] = {
    # Oracle's one number type: NUMBER(10) has more digits than an INT, NUMBER(1) is a whole number of one digit; a vector is stored as its text
    "oracle": {"INT": "BIGINT", "BOOLEAN": "INT", "VECTOR": "VARCHAR"},
    # an array of floats has no size in Spark, ClickHouse and Iceberg
    "spark": {"VECTOR": "FLOAT[]"},
    "clickhouse": {"VECTOR": "FLOAT[]"},
    "iceberg": {"VECTOR": "FLOAT[]"},
}
# a table that is not in memory has a primary key in ClickHouse (ORDER BY) and Spark has none (its NOT NULL stays): the key of the suite is not read
HAS_NO_PRIMARY_KEY = {"spark", "clickhouse"}
# a ClickHouse Array cannot be Nullable: it is empty instead
CANNOT_BE_MISSING = {"clickhouse": {"VECTOR"}}
# Spark's catalog keeps the case of a column and loses it in a database and a table
LOWER_CASE_NAMES = {"spark"}


def _kind(written: str) -> str:
    return re.sub(r"\(.*\)", "", re.sub(r"\s+", "", written).upper())


def expected_repository(backend: str, suite: str) -> DataStore:
    """The tables a reader of the backend gives for the suite, worked out from its ``schema.sql`` and the rules above, in the order of the draft: by schema and table."""
    reads, fold = READS_BACK_AS.get(backend, {}), (str.lower if backend in LOWER_CASE_NAMES else str)
    repository = DataCatalog("db") if backend == "iceberg" else Database("db")
    schemas: dict[str, Schema] = {}
    for table in sorted(suite_data.tables(suite), key=lambda t: t.name):
        schema_name, _, name = table.name.rpartition(".")
        schema = schemas.get(fold(schema_name)) or schemas.setdefault(fold(schema_name), Schema(fold(schema_name), repository))
        columns = []
        for column, type_ in engine_ddl.split_columns(table.columns):
            written = re.sub(r"\s+", "", type_).upper()
            key = column in table.primary_key and backend not in HAS_NO_PRIMARY_KEY
            required = (column in table.primary_key or column in table.not_null or _kind(written) in CANNOT_BE_MISSING.get(backend, set()))
            columns.append(Column(column, reads.get(_kind(written), written), primary_key=key, nullable=not required))
        Table(fold(name), columns, schema)
    return repository


def draft(repository: DataStore, suite: str) -> str:
    """A reader's result as the draft mapping: the order is by schema and table (the order the tables are read in is the backend's), the columns as they were read."""
    repository.name = "db"
    repository.schemas.sort(key=lambda schema: schema.name)
    for schema in repository.schemas:
        schema.tables.sort(key=lambda table: table.name)
    return draft_from_repository(f"Tables of {suite}", repository) + "\n"


def text(backend: str, suite: str) -> str:
    """The expected draft mapping of a backend's reader for the suite."""
    return draft(expected_repository(backend, suite), suite)


def schemas_of(suite: str) -> list[str]:
    """The schemas the suite's tables are in (a reader is asked for these, which also tests ``include_schemas``)."""
    return sorted({table.name.rpartition(".")[0] for table in suite_data.tables(suite)})


def path(engine: str, suite: str) -> Path:
    return sql_specs_root(engine) / "specs" / suite / FILE


def read(engine: str, suite: str) -> str:
    return path(engine, suite).read_text(encoding="utf-8")


def sync_all() -> dict[Path, str]:
    """Each engine's ``schema.md`` of each suite, as it is written from the suite's ``schema.sql``."""
    return {path(engine, suite.name): text(engine, suite.name) for engine in ENGINES for suite in SUITES}


def write_all() -> None:
    for file, content in sync_all().items():
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")
