"""The ported Legend tests as files, in the layout of datafinder_specs (see datafinder_examples_tests/spec_files.py), under ``datafinder_legend_tests/specs``.

A ported spec is only its name and its query in Python: ``ported("testSimple", lambda f: ...)``. The rest of it is files, which are the master of what it expects:

    <suite>/schema.sql                       the tables of Legend's test data that the suite's specs read (the suite is a data set: simple, business_date, ...)
    <suite>/suite.json                       the CSV of the rows of each table (in ``data/``)
    <suite>/<group>/<name>.json              the query, the finder and mapping, the Legend test it was ported from, and what the finder differs in
    <suite>/<group>/<name>.csv               the rows Legend's test gives: the rows it asserts, or its SQL run on H2, as Legend does (typed, see typed_csv)
    <suite>/<group>/<name>.legend.sql        the SQL Legend asserts for the test, which the finder's SQL is compared with (see sql_compare)

A group is the specs of one finder that a Python module writes together. ``uv run datafinder_legend_tests/tools/write_legend_files.py`` writes the JSON of
a new or changed query again; the rest is written once from Legend by the same tool (see its help).
"""
from __future__ import annotations

import dataclasses
import importlib
import json
import os
import pkgutil
import re
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Iterator

from datafinder_examples_tests import typed_csv
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

from datafinder_legend_tests.data_sets import DATA_SETS, FILE_DATA
from datafinder_legend_tests.legend import BACKEND, _unsupported_query

SPECS = Path(__file__).resolve().parents[2] / "specs"
GENERATED = ("name", "finder", "mapping", "query_text", "query")


@dataclass(frozen=True)
class Located:
    """A ported spec and where its files are: the suite (the data set its mapping runs on) and the group (its FinderSpec)."""
    suite: str
    group: str
    module: str
    spec: FinderSpec
    expectation: TestExpectation

    @property
    def folder(self) -> Path:
        return SPECS / self.suite / self.group

    @property
    def stem(self) -> str:
        """The name of the files of the spec: its name, with ``::`` (``rtrim::testProject``) written ``__``."""
        return self.expectation.name.replace("::", "__")

    def path(self, extension: str) -> Path:
        return self.folder / f"{self.stem}{extension}"


def pure_file_of(module: str) -> str:
    """The Pure file that a spec module ports, from its docstring (``Ported from ... ``tds/tests/testTDSJoin.pure```)."""
    match = re.search(r"``([\w/]+\.pure)``", importlib.import_module(module).__doc__ or "")
    if match is None:
        raise ValueError(f"{module} does not say in its docstring which Pure file it ports: ``path/to/testX.pure``")
    return match.group(1)


def data_of(mapping_file: str, pure_file: str) -> str:
    """The script of Legend's data that the specs of a mapping and of a Pure file run on."""
    return FILE_DATA.get(pure_file, DATA_SETS[mapping_file])


def suite_of(mapping_file: str, pure_file: str = "") -> str:
    """The suite of the specs of a mapping and a Pure file: the name of the data they run on, ``tests/simple_data.sql`` being ``simple``."""
    return Path(data_of(mapping_file, pure_file)).stem.removesuffix("_data")


def _group(variable: str) -> str:
    """The name of a group: the name of its FinderSpecs variable in lower case, without the ending that every one has."""
    return re.sub(r"_SPECS$", "", variable).lower()


def is_ported(expectation: TestExpectation) -> bool:
    return expectation.query is not _unsupported_query and BACKEND not in expectation.skip_backends


@cache
def ported_specs() -> list[Located]:
    """Every ported spec of the ``*_specs`` modules, in the order the modules and their variables give them."""
    import datafinder_legend_tests
    found: list[Located] = []
    seen: dict[tuple[str, str, str], str] = {}
    for info in sorted(pkgutil.walk_packages(datafinder_legend_tests.__path__, "datafinder_legend_tests."), key=lambda i: i.name):
        if not info.name.endswith("_specs"):
            continue
        module = importlib.import_module(info.name)
        for variable, value in vars(module).items():
            if not isinstance(value, FinderSpec):
                continue
            for expectation in value.expectations:
                if not is_ported(expectation):
                    continue
                suite, group = suite_of(value.mapping_file, pure_file_of(info.name)), _group(variable)
                key = (suite, group, expectation.name)
                if key in seen:
                    raise ValueError(f"The spec {expectation.name!r} of the group {group!r} of the suite {suite!r} is in {info.name} and in {seen[key]}")
                seen[key] = info.name
                found.append(Located(suite, group, info.name, value, expectation))
    return found


@dataclass
class Files:
    """What the files of a ported spec say."""
    document: dict
    columns: list[str]
    types: list[str]
    rows: list[list[Any]]
    legend_sql: str

    @property
    def source(self) -> str:
        return self.document["source"]

    @property
    def known_gaps(self) -> dict[str, str]:
        return self.document.get("known_gaps", {})


def files(located: Located) -> Files:
    document = json.loads(located.path(".json").read_text(encoding="utf-8"))
    columns, types, rows = typed_csv.read(located.folder.joinpath(document["result"]).read_text(encoding="utf-8"))
    legend_sql = located.folder.joinpath(document["legend_sql"]).read_text(encoding="utf-8").strip()
    return Files(document, columns, types, [list(row) for row in rows], legend_sql)


def expectation_of(located: Located, spec_files: Files) -> TestExpectation:
    """The expectation with what its files say: the test it is of, the SQL it is compared with, and where it differs."""
    return dataclasses.replace(located.expectation, source=spec_files.source, equivalent_sql={BACKEND: spec_files.legend_sql},
                               known_gaps=spec_files.known_gaps)


# --- the data of a suite ------------------------------------------------------------------------------------------------------------------------

_TABLE = re.compile(r"^CREATE TABLE\s+(\S+)\s*\((.*)\)\s*$", re.DOTALL | re.IGNORECASE)


def _statements(suite: str) -> list[str]:
    text = "\n".join(line for line in (SPECS / suite / "schema.sql").read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def _data(suite: str) -> dict[str, str]:
    return json.loads((SPECS / suite / "suite.json").read_text(encoding="utf-8"))["data"]


def load_duckdb(connection: Any, suite: str) -> None:
    """Create the schemas and tables of the suite in a DuckDB connection, and load each table from its CSV."""
    rows = _data(suite)
    for statement in _statements(suite):
        connection.execute(statement)
        match = _TABLE.match(statement)
        if match is not None and match.group(1) in rows:
            name = match.group(1)
            connection.execute(f"INSERT INTO {name} SELECT * FROM read_csv('{SPECS / 'data' / rows[name]}', header=true, auto_detect=true, allow_quoted_nulls=false)")


@contextmanager
def seeded_suite(suite: str) -> Iterator[Path]:
    """Run queries against a fresh ``test.db`` in a temporary directory, seeded with the data of the suite.

    The engines connect to ``test.db`` relative to the working directory, so the directory is changed for the duration and restored after.
    """
    import duckdb

    from datafinder import QueryRunnerBase
    from datafinder_duckdb.duckdb_engine import DuckDbConnect

    previous = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            connection = duckdb.connect("test.db")
            try:
                load_duckdb(connection, suite)
            finally:
                connection.close()
            QueryRunnerBase.clear()
            QueryRunnerBase.register(DuckDbConnect)
            yield Path(tmp) / "test.db"
        finally:
            os.chdir(previous)
