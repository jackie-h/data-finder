"""What a backend's catalog reader (``mapping_markdown.catalog_reader``) must give for the tables of a suite, checked against the suite's checked-in mapping.

A suite's tables are made with the engine's DDL, a reader reads them back, and the draft mapping (``draft_from_repository``) is written from what it read, in memory:
nothing is saved. Its columns, in the order of each table, with their types, are compared with those of the suite's own mapping markdown (``mappings/``), which says
what the tables are. (Only the finance mapping is checked for now: ``MAPPINGS``.)

A backend that cannot hold a type as the mapping writes it reads it back as another one: Oracle has no INT or BOOLEAN (a NUMBER(10) and a NUMBER(1)), and Spark has the
names of its databases and tables in lower case. Those are ``READS_BACK_AS`` and ``LOWER_CASE_NAMES``; any other difference fails the test.
"""
from __future__ import annotations

import re

from datafinder_examples import example_path
from mapping_markdown.markdown_mapping import draft_from_repository

# suite -> its mapping markdown: the master of its tables' columns
MAPPINGS = {"finance": "finance_mapping.md"}

# the type of the mapping -> the type the reader gives, for a backend that has it as another; the reason is the comment
READS_BACK_AS: dict[str, dict[str, str]] = {
    # Oracle's one number type: NUMBER(10) has more digits than an INT, and NUMBER(1), a BOOLEAN, is a whole number of one digit
    "oracle": {"INT": "BIGINT", "BOOLEAN": "INT"},
}
# Spark's catalog keeps the case of a column and loses it in a database and a table
LOWER_CASE_NAMES = {"spark"}

Columns = dict[tuple[str, str], list[tuple[str, str]]]


def columns_of(markdown: str) -> Columns:
    """(schema, table) -> [(column, type)] of the column tables of a mapping markdown, in order."""
    found: Columns = {}
    schema, key, headers = "", None, []
    for line in markdown.splitlines():
        if line.startswith("### Schema:"):
            schema, key = line.removeprefix("### Schema:").strip(), None
        elif line.startswith("#"):
            table = re.match(r"####\s+Table:\s+(\S+)", line)
            key, headers = ((schema, table.group(1)) if table else None), []
            if key:
                found[key] = []
        elif line.startswith("|") and key:
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            if cells[0] == "Column":
                headers = cells
            elif headers and "Type" in headers and not set(line) <= set("|-: "):
                found[key].append((cells[0], cells[headers.index("Type")]))
    return found


def expected(backend: str, suite: str) -> Columns:
    """The columns a reader of the backend must give: those of the suite's mapping, with the types the backend reads back as another."""
    reads = READS_BACK_AS.get(backend, {})
    fold = str.lower if backend in LOWER_CASE_NAMES else str
    return {(fold(schema), fold(table)): [(column, reads.get(type_, type_)) for column, type_ in columns]
            for (schema, table), columns in columns_of(example_path(MAPPINGS[suite]).read_text(encoding="utf-8")).items()}


def schemas_of(suite: str) -> list[str]:
    """The schemas of the suite's mapping: the reader is asked for these, which also tests ``include_schemas``."""
    return sorted({schema for schema, _ in columns_of(example_path(MAPPINGS[suite]).read_text(encoding="utf-8"))})


def check(repository, backend: str, suite: str) -> None:
    """The draft mapping written from what the reader read has the columns and types of the suite's mapping."""
    repository.name = "db"
    generated = columns_of(draft_from_repository(f"Tables of {suite}", repository))
    assert generated == expected(backend, suite), f"{backend} {suite}: the draft mapping of the tables read is not the checked-in mapping's columns"
