"""The tables of a suite: the statements of its schema.sql, and the CSV that holds the rows of each table (suite.json).

An engine runs the statements of ``schema.sql`` in its own spelling of the types and loads each table from its CSV: ``load_duckdb`` does it for
DuckDB, and ``tables`` gives the Spark harness the columns and the CSV of each table.

A suite whose data is too big to ship as files (TPC-BiH) has a ``generate`` entry in its suite.json: the script, in the specs folder, that writes the CSV
files that ``data`` names. It is run once, into a temporary folder, the first time a CSV of the suite is asked for.
"""
from __future__ import annotations

import atexit
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from datafinder_examples_tests.spec_files import specs_folder
from datafinder_examples_tests.tables import TableData

_TABLE = re.compile(r"^CREATE TABLE\s+(\S+)\s*\((.*)\)\s*$", re.DOTALL | re.IGNORECASE)
_CONSTRAINT = re.compile(r"\s+(PRIMARY\s+KEY|NOT\s+NULL)\b", re.IGNORECASE)


def statements(suite: str) -> list[str]:
    """The statements of the suite's schema.sql, without the comments."""
    text = "\n".join(line for line in (specs_folder() / suite / "schema.sql").read_text(encoding="utf-8").splitlines()
                     if not line.lstrip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def data(suite: str) -> dict[str, str]:
    """The CSV of each table of the suite, by the name of the table as the mapping reads it."""
    return json.loads((specs_folder() / suite / "suite.json").read_text(encoding="utf-8"))["data"]


_GENERATED: dict[str, Path] = {}


def _generated_folder(suite: str, script: str) -> Path:
    """The folder with the CSV files that the suite's script writes (run once for the process)."""
    if suite not in _GENERATED:
        folder = Path(tempfile.mkdtemp(prefix=f"{suite}_"))
        atexit.register(shutil.rmtree, folder, ignore_errors=True)
        subprocess.run([sys.executable, str(specs_folder() / script), "--out", str(folder)], check=True, capture_output=True, text=True)
        _GENERATED[suite] = folder
    return _GENERATED[suite]


def _generates(suite: str) -> str | None:
    """The script of the suite that writes its CSV files, if it has one."""
    return json.loads((specs_folder() / suite / "suite.json").read_text(encoding="utf-8")).get("generate")


def csv_path(suite: str, csv: str) -> Path:
    """The file of a CSV of the suite: in the specs folder's ``data``, or a file that the suite's ``generate`` script writes."""
    script = _generates(suite)
    if script is None:
        from datafinder_examples import example_path
        return example_path(csv)
    return _generated_folder(suite, script) / csv


def _csv(suite: str, name: str) -> str | None:
    """The CSV of a table: its name in ``specs/data``, or for a suite that generates its data the whole path of the generated file."""
    found = data(suite).get(name)
    if found is None or not _generates(suite):
        return found
    return str(csv_path(suite, found))


def tables(suite: str) -> list[TableData]:
    """The tables a suite creates, each with its columns and the CSV of its rows (none for a table with no rows). A table with no schema is in ``main``."""
    found = []
    for statement in statements(suite):
        match = _TABLE.match(statement)
        if match is not None:
            name, columns = match.groups()
            plain, keys, required = [], [], []
            for part in re.split(r",\s*(?![^()]*\))", columns):  # a column's type can have a comma in it: DECIMAL(18,2)
                constraints = {" ".join(each.upper().split()) for each in _CONSTRAINT.findall(part)}
                column = part.split()[0]
                (keys if "PRIMARY KEY" in constraints else required if "NOT NULL" in constraints else []).append(column)
                plain.append(_CONSTRAINT.sub("", part).strip())
            found.append(TableData(name if "." in name else f"main.{name}", ", ".join(plain), _csv(suite, name), tuple(keys), tuple(required)))
    return found


def load_duckdb(connection: Any, suite: str) -> None:
    """Create the schemas and tables of the suite in a DuckDB connection, and load each table from its CSV."""
    from datafinder_examples_tests import engine_ddl
    rows = data(suite)
    for statement in engine_ddl.read("duckdb", suite):
        connection.execute(statement)
        match = _TABLE.match(statement)
        if match is not None and match.group(1) in rows:
            name = match.group(1)
            connection.execute(f"INSERT INTO {name} SELECT * FROM read_csv_auto('{csv_path(suite, rows[name])}')")
