"""The files of the ported Legend tests (legend_files.py) are what the Python says, and nothing is missing or left over."""
import json

import pytest

from datafinder_examples_tests import query_json, typed_csv
from datafinder_legend_tests.legend import BACKEND, NULL_ORDER, ROWS
from datafinder_legend_tests.legend_files import GENERATED, SPECS, files, ported_specs

_CASES = ported_specs()
_IDS = [f"{l.suite}-{l.group}-{l.expectation.name}" for l in _CASES]


@pytest.mark.parametrize("located", _CASES, ids=_IDS)
def test_the_json_is_the_query_of_the_python(located):
    """Run ``uv run datafinder_legend_tests/tools/write_legend_files.py json`` to write it again after a query changes."""
    document = json.loads(located.path(".json").read_text(encoding="utf-8"))
    query = query_json.record(located.expectation.query)
    assert {key: document[key] for key in GENERATED} == {"name": located.expectation.name, "finder": located.spec.finder_name,
                                                         "mapping": located.spec.mapping_file, "query_text": query_json.render(query), "query": query}


@pytest.mark.parametrize("located", _CASES, ids=_IDS)
def test_a_spec_has_its_rows_its_sql_and_its_test(located):
    spec_files = files(located)
    assert spec_files.source.endswith(f"::{located.expectation.name}") or located.expectation.name in spec_files.source
    assert spec_files.legend_sql.lower().startswith(("select", "with", "(")), spec_files.legend_sql
    assert spec_files.columns and len(spec_files.columns) == len(spec_files.types)
    assert all(len(row) == len(spec_files.columns) for row in spec_files.rows)
    assert set(spec_files.known_gaps) <= {BACKEND, ROWS, NULL_ORDER}, spec_files.known_gaps
    assert all(reason for reason in spec_files.known_gaps.values())


def test_every_file_of_the_suites_is_of_a_spec():
    expected = set()
    for located in _CASES:
        document = json.loads(located.path(".json").read_text(encoding="utf-8"))
        expected |= {located.path(".json"), located.folder / document["result"], located.folder / document["legend_sql"]}
    found = {p for suite in SPECS.iterdir() if suite.is_dir() and suite.name != "data" for p in suite.glob("*/*") if p.is_file()}
    assert sorted(found - expected) == [] and sorted(expected - found) == []


def test_every_suite_has_its_tables_and_every_csv_is_of_one():
    named = set()
    for suite in SPECS.iterdir():
        if not suite.is_dir() or suite.name == "data":
            continue
        assert (suite / "schema.sql").is_file(), suite
        tables = json.loads((suite / "suite.json").read_text(encoding="utf-8"))["data"]
        named |= set(tables.values())
        for csv_file in tables.values():
            assert (SPECS / "data" / csv_file).is_file(), csv_file
    assert sorted({p.name for p in (SPECS / "data").glob("*.csv")} - named) == []


def test_a_result_is_read_as_the_typed_csv_it_was_written_as():
    for located in _CASES[:25]:
        text = located.folder.joinpath(f"{located.stem}.csv").read_text(encoding="utf-8")
        columns, types, rows = typed_csv.read(text)
        assert typed_csv.write(columns, types, [list(r) for r in rows]) == text
