"""
Runs ORGCHART_FINDER_SPECS (self-join, manager navigation), ORGCHART_AGGREGATE_FINDER_SPECS (aggregates over
a to-many association), ORGCHART_EXISTS_FINDER_SPECS (exists on a to-many association) and
ORGCHART_DATE_FINDER_SPECS (date functions of the start date) against the DuckDB backend.
"""
import shutil
import sys
import tempfile

import duckdb
import pytest

from datafinder import QueryRunnerBase
from datafinder_generator.generator import generate
from datafinder_duckdb.duckdb_engine import DuckDbConnect
from mapping_markdown.markdown_mapping import load
from datafinder_examples import example_path
from datafinder_examples_tests.suite_data import load_duckdb

from datafinder_examples_tests.orgchart_specs import (
    ORGCHART_AGGREGATE_FINDER_SPECS,
    ORGCHART_AGGREGATE_STATISTICS_FINDER_SPECS,
    ORGCHART_DATE_FINDER_SPECS,
    ORGCHART_EXISTS_FINDER_SPECS,
    ORGCHART_FINDER_SPECS,
)

_MODS = ["employee_finder", "employee_finder_base"]


@pytest.fixture(scope="module")
def employee_finder():
    QueryRunnerBase.clear()
    QueryRunnerBase.register(DuckDbConnect)
    tmp = tempfile.mkdtemp()
    for m in _MODS:
        sys.modules.pop(m, None)
    sys.path.insert(0, tmp)

    mapping = load(str(example_path(ORGCHART_FINDER_SPECS.mapping_file)))
    generate(mapping, tmp)

    conn = duckdb.connect("test.db")
    load_duckdb(conn, "orgchart")
    conn.close()

    from employee_finder import EmployeeFinder  # pyright: ignore[reportMissingImports]
    yield EmployeeFinder()

    if tmp in sys.path:
        sys.path.remove(tmp)
    for m in _MODS:
        sys.modules.pop(m, None)
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.parametrize(
    "expectation", ORGCHART_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_orgchart(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", ORGCHART_AGGREGATE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_orgchart_aggregate(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", ORGCHART_EXISTS_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_orgchart_exists(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", ORGCHART_DATE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_orgchart_date(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", ORGCHART_AGGREGATE_STATISTICS_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_orgchart_aggregate_statistics(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")
