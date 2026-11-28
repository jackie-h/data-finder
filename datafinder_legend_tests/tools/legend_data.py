"""Dev-time: the data of a suite as files. Legend's test data is a script of drop, create and insert statements; run on H2, as Legend does, it gives the tables as
the tests read them, written as the ``schema.sql`` of the suite, and a CSV for each table that has rows (``suite.json`` names it)."""
from __future__ import annotations

import csv
import io
import json
import re
from pathlib import Path

import h2

from datafinder_legend_tests import legend_path
from datafinder_legend_tests.data_sets import DATA_SETS, FILE_DATA
from datafinder_legend_tests.legend_files import SPECS, load_duckdb

_TYPES = {"varchar": "VARCHAR", "int": "INT", "integer": "INT", "date": "DATE", "timestamp": "TIMESTAMP", "float": "DOUBLE", "double": "DOUBLE",
          "boolean": "BOOLEAN", "bit": "BOOLEAN"}
_CONSTRAINTS = ("primary key", "foreign key", "constraint", "unique", "key ")


def data_files() -> dict[str, Path]:
    """Each suite and the script of Legend's data that it runs on."""
    scripts = [*DATA_SETS.values(), *FILE_DATA.values()]
    return {Path(data).stem.removesuffix("_data"): legend_path(data) for data in scripts}


def _split(body: str) -> list[str]:
    columns, depth, current = [], 0, ""
    for ch in body:
        depth += ch == "("
        depth -= ch == ")"
        if ch == "," and depth == 0:
            columns.append(current.strip())
            current = ""
        else:
            current += ch
    columns.append(current.strip())
    return columns


def _tables(script: str) -> tuple[list[str], dict[str, list[tuple[str, str]]]]:
    """The schemas the script creates, and each table it creates, in order, with the name and the type of each column (the last create of a table wins)."""
    schemas: list[str] = []
    tables: dict[str, list[tuple[str, str]]] = {}
    for line in script.splitlines():
        text = line.strip().rstrip(";")
        lower = text.lower()
        schema = re.match(r"create schema\s+(?:if not exists\s+)?(\w+)", text, re.I)
        table = re.match(r"create table\s+(?:if not exists\s+)?([\w.]+)\s*\(", text, re.I)
        if schema is not None:
            schemas.append(schema.group(1))
        elif table is not None:
            name = table.group(1)
            columns = []
            for definition in _split(text[text.index("(") + 1:text.rindex(")")]):
                if definition.lower().startswith(_CONSTRAINTS):
                    continue
                column, kind = definition.split(None, 1)
                columns.append((column, _TYPES[re.sub(r"\(.*", "", kind.split()[0]).lower()]))
            tables.pop(name, None)
            tables[name] = columns
    return schemas, tables


def _cell(text: str | None, kind: str) -> str:
    if text is None:
        return ""
    if text == "":
        return '""'
    if kind == "DOUBLE":
        text = repr(float(text))
    elif kind == "TIMESTAMP":
        text = text.removesuffix(".0")
    if any(c in text for c in ',"\r\n'):
        return '"' + text.replace('"', '""') + '"'
    return text


def write_suite_data(suite: str, script: Path) -> None:
    """The schema, the suite.json and the CSV of each table of the suite."""
    schemas, tables = _tables(script.read_text(encoding="utf-8"))
    results = h2.run([script], [f"select * from {name}" for name in tables])
    folder = SPECS / suite
    folder.mkdir(parents=True, exist_ok=True)
    (SPECS / "data").mkdir(exist_ok=True)
    lines = [f"-- The tables of Legend's test data that the specs of this suite read (from {script.name}, run on H2 as Legend runs it). It first drops what an earlier run made,",
             "-- so it can run on any database. suite.json names the CSV of the rows of each table.", ""]
    for schema in dict.fromkeys(schemas):
        lines += [f"DROP SCHEMA IF EXISTS {schema} CASCADE;", f"CREATE SCHEMA IF NOT EXISTS {schema};"]
    lines.append("")
    data: dict[str, str] = {}
    for (name, columns), result in zip(tables.items(), results):
        if not result["ok"]:
            raise RuntimeError(f"{suite}: {name}: {result['error']}")
        if "." not in name:
            lines.append(f"DROP TABLE IF EXISTS {name};")
        lines.append(f"CREATE TABLE {name} ({', '.join(f'{c} {t}' for c, t in columns)});")
        if result["rows"]:
            file = f"{suite}_{name.replace('.', '_')}.csv"
            out = io.StringIO()
            out.write(",".join(c for c, _ in columns) + "\n")
            for row in result["rows"]:
                out.write(",".join(_cell(cell, kind) for cell, (_, kind) in zip(row, columns)) + "\n")
            (SPECS / "data" / file).write_text(out.getvalue(), encoding="utf-8")
            data[name] = file
    (folder / "schema.sql").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (folder / "suite.json").write_text(json.dumps({"data": data}, indent=2) + "\n", encoding="utf-8")


def verify_suite_data(suite: str, script: Path) -> list[str]:
    """What differs between the tables as H2 has them and as the files of the suite load into DuckDB."""
    import duckdb
    _, tables = _tables(script.read_text(encoding="utf-8"))
    results = h2.run([script], [f"select * from {name}" for name in tables])
    connection = duckdb.connect(":memory:")
    load_duckdb(connection, suite)
    problems = []
    for (name, columns), result in zip(tables.items(), results):
        kinds = [k for _, k in columns]
        loaded = connection.execute(f"select * from {name}").fetchall()
        expected = [tuple(_canonical(cell, kind) for cell, kind in zip(row, kinds)) for row in result["rows"]]
        actual = [tuple(_canonical_loaded(v, kind) for v, kind in zip(row, kinds)) for row in loaded]
        if sorted(map(repr, expected)) != sorted(map(repr, actual)):
            problems.append(f"{suite}.{name}: {len(expected)} rows in H2, {len(actual)} loaded; first difference {next((e for e in expected if e not in actual), None)}")
    return problems


def _canonical(text: str | None, kind: str):
    if text is None:
        return None
    if kind == "INT":
        return int(text)
    if kind == "DOUBLE":
        return float(text)
    if kind == "DATE":
        return text
    if kind == "TIMESTAMP":  # DuckDB keeps a timestamp to the microsecond
        text = text.removesuffix(".0")
        return re.sub(r"(\.\d{6})\d+$", r"\1", text)
    return text


def _canonical_loaded(value, kind: str):
    if value is None:
        return None
    if kind == "DATE":
        return value.isoformat()
    if kind == "TIMESTAMP":
        return value.isoformat(sep=" ")
    if kind == "DOUBLE":
        return float(value)
    return value


def main() -> None:
    problems = []
    for suite, script in sorted(data_files().items()):
        write_suite_data(suite, script)
        problems += verify_suite_data(suite, script)
    for problem in problems:
        print("DIFFERENT", problem)
    print(f"wrote the data of {len(data_files())} suites, {len(problems)} differences")


if __name__ == "__main__":
    main()
