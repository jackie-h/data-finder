"""What every backend's catalog reader (``mapping_markdown.catalog_reader``) must give, as the specs say what every engine must return.

A suite's ``schema.sql`` is the master of its tables. Each backend's tests create the suite's tables (with the DDL of the engine, ``engine_ddl``; for Iceberg, the
schemas that its harness writes from the same columns), read them back with the backend's reader, and ``check_tables`` compares the result with the tables that
``schema.sql`` has: the same schemas, tables and columns in the same order, each column with the type the suite wrote. The expected tables are worked out from
``schema.sql``, not from what a reader returned.

A backend that cannot hold a type as the suite wrote it reads it back as another one: Oracle has no INT or BOOLEAN (a NUMBER(10) and a NUMBER(1)) and keeps a vector
as text, and Spark, ClickHouse and Iceberg keep a vector as an array of floats of no size. Those are listed in ``READS_BACK_AS``, each with its reason; any other
difference fails the test.
"""
from __future__ import annotations

import re
from collections import defaultdict

from datafinder_examples_tests import engine_ddl, suite_data
from datafinder_examples_tests.spec_files import SUITES

# (backend, the type as the suite writes it, without its size) -> the type the reader gives. Why each is not the same:
READS_BACK_AS: dict[str, dict[str, str]] = {
    # Oracle's one number type: NUMBER(10) is more digits than an INT has, and NUMBER(1) is a whole number of one digit; a vector is stored as its text
    "oracle": {"INT": "BIGINT", "BOOLEAN": "INT", "VECTOR": "VARCHAR"},
    # an array of floats has no size in Spark, ClickHouse and Iceberg
    "spark": {"VECTOR": "FLOAT[]"},
    "clickhouse": {"VECTOR": "FLOAT[]"},
    "iceberg": {"VECTOR": "FLOAT[]"},
}

# (backend) -> the types, as the suite writes them, whose column cannot be missing in that backend's table: ClickHouse's Array cannot be Nullable (it is empty instead)
REQUIRED_AS_WRITTEN: dict[str, set[str]] = {"clickhouse": {"VECTOR"}}

# the suites whose tables are read: every one, in the order of the specs
SUITE_NAMES = [suite.name for suite in SUITES]


def _written(type_: str) -> str:
    """The type as the suite wrote it, with no space in its size: ``DECIMAL(18,2)``."""
    return re.sub(r"\s+", "", type_.strip()).upper()


def expected_tables(suite: str, backend: str) -> dict[tuple[str, str], list[tuple[str, str]]]:
    """The (schema, table) -> [(column, type)] that a reader of the backend gives for the suite's tables, from its ``schema.sql``."""
    reads = READS_BACK_AS.get(backend, {})
    found: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for table in suite_data.tables(suite):
        schema, _, name = table.name.rpartition(".")
        columns = []
        for column, type_ in engine_ddl.split_columns(table.columns):
            written = _written(type_)
            kind = re.sub(r"\(.*\)", "", written)
            columns.append((column, reads.get(kind, written)))
        found[(schema, name)] = columns
    return found


def schemas_of(suite: str) -> list[str]:
    """The schemas the suite's tables are in: the reader is asked for these, which also checks its ``include_schemas``."""
    return sorted({schema for schema, _ in expected_tables(suite, "duckdb")})


def read_tables(repository, fold_case: bool = False) -> dict[tuple[str, str], list[tuple[str, str]]]:
    """A reader's result as (schema, table) -> [(column, type)]. ``fold_case`` is for a backend that does not keep the case of a name (Spark's tables)."""
    fold = str.lower if fold_case else str
    return {(fold(schema.name), fold(table.name)): [(column.name, column.type) for column in table.columns]
            for schema in repository.schemas for table in schema.tables}


def check_tables(repository, suite: str, backend: str, fold_case: bool = False) -> None:
    """The reader read exactly the tables of the suite, with the columns and types that ``schema.sql`` has (every column can be missing and none is a key, as the DDL has no NOT NULL or key)."""
    expected = expected_tables(suite, backend)
    if fold_case:
        expected = {(schema.lower(), table.lower()): columns for (schema, table), columns in expected.items()}
    got = read_tables(repository, fold_case)
    assert sorted(got) == sorted(expected), f"{backend} {suite}: tables {sorted(got)} != {sorted(expected)}"
    problems = defaultdict(list)
    for key, columns in expected.items():
        if [name.lower() if fold_case else name for name, _ in got[key]] != [name.lower() if fold_case else name for name, _ in columns]:
            problems[key].append(f"columns {[n for n, _ in got[key]]} != {[n for n, _ in columns]}")
        elif [type_ for _, type_ in got[key]] != [type_ for _, type_ in columns]:
            problems[key].append(f"types {[t for _, t in got[key]]} != {[t for _, t in columns]}")
    assert not problems, f"{backend} {suite}: {dict(problems)}"
    required = REQUIRED_AS_WRITTEN.get(backend, set())
    for table in suite_data.tables(suite):
        schema, _, name = table.name.rpartition(".")
        key = (schema.lower(), name.lower()) if fold_case else (schema, name)
        written = {column: re.sub(r"\(.*\)", "", _written(type_)) for column, type_ in engine_ddl.split_columns(table.columns)}
        read = next(t for s in repository.schemas for t in s.tables if (s.name, t.name) == (schema, name) or ((s.name.lower(), t.name.lower()) == key and fold_case))
        for column in read.columns:
            kind = next((v for k, v in written.items() if k == column.name or (fold_case and k.lower() == column.name.lower())))
            assert column.nullable == (kind not in required) and not column.primary_key, f"{backend} {suite} {name}.{column.name} ({kind})"


def check_keyed(repository, schema: str, table: str) -> None:
    """A table of an ``ID`` that is its primary key and a ``NAME`` that is not: the key is read, and a key cannot be missing."""
    found = next(t for s in repository.schemas if s.name == schema for t in s.tables if t.name == table)
    by_name = {column.name: column for column in found.columns}
    assert [column.name for column in found.primary_key] == ["ID"]
    assert not by_name["ID"].nullable and by_name["ID"].type in ("INT", "BIGINT")
    assert by_name["NAME"].nullable and not by_name["NAME"].primary_key and by_name["NAME"].type == "VARCHAR"


def mapping_files(suite: str) -> list[str]:
    """The mapping files that the suite's specs read."""
    from datafinder_examples_tests import spec_files
    return sorted({spec.mapping_file for spec in spec_files.groups(next(s for s in SUITES if s.name == suite)).values()})


def _properties(markdown: str) -> dict[tuple[str, str], str]:
    """(table heading, column) -> property, of each column table of a mapping."""
    found: dict[tuple[str, str], str] = {}
    table, headers = "", []
    for line in markdown.splitlines():
        if line.startswith("#"):
            table, headers = (line, []) if line.startswith("#### Table:") else ("", [])
        elif line.startswith("|") and table:
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            if cells[0] == "Column":
                headers = cells
            elif headers and not set(line) <= set("|-: "):
                at = next((i for i, h in enumerate(headers) if h.startswith("Property")), None)
                if at is not None:
                    found[(table, cells[0])] = cells[at] if at < len(cells) else ""
    return found


def check_mapping_refresh(repository, suite: str, fold_case: bool = False) -> None:
    """The mappings of the suite, refreshed from the tables the reader read (those the mapping has: ``existing_only``), keep the property of every column that
    the database still has. (A mapping can be shared by suites whose tables differ: a column that a suite's table lacks is removed, as refresh does.)
    The types, keys and nullability are the database's, which has the suite's DDL: no key and no NOT NULL."""
    from datafinder_examples import example_path
    from mapping_markdown.refresh import refresh_mapping_content
    fold = str.lower if fold_case else str
    have = {(fold(table.name), fold(column.name)) for schema in repository.schemas for table in schema.tables for column in table.columns}
    for mapping in mapping_files(suite):
        original = example_path(mapping).read_text(encoding="utf-8")
        refreshed = refresh_mapping_content(original, repository, existing_only=True)
        kept = {}
        for (heading, column), prop in _properties(original).items():
            found_table = re.match(r"####\s+Table:\s+(\S+)", heading)
            assert found_table is not None
            table = found_table.group(1)
            table_exists = any(t == fold(table) for t, _ in have)
            if not table_exists or (fold(table), fold(column)) in have:
                kept[(heading, column)] = prop
        assert _properties(refreshed) == kept, f"{suite}: refreshing {mapping} lost a column that the tables have, or a property"
