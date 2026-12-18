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

from datafinder_examples_tests.error_specs import LOGIN_EVENT_ERROR_FINDER_SPECS, ORGCHART_ERROR_FINDER_SPECS
from datafinder_examples_tests.orgchart_specs import (
    ORGCHART_AGGREGATE_FINDER_SPECS,
    ORGCHART_AGGREGATE_STATISTICS_FINDER_SPECS,
    ORGCHART_DATE_FINDER_SPECS,
    ORGCHART_EXISTS_FINDER_SPECS,
    ORGCHART_FINDER_SPECS,
    ORGCHART_SHIFT_FINDER_SPECS,
    EMPLOYEE_LOGIN_FINDER_SPECS,
    LEVEL_FINDER_SPECS,
    LOGIN_EVENT_FINDER_SPECS,
    REVIEW_FINDER_SPECS,
    SALARY_FINDER_SPECS,
)

_MODS = ["employee_finder", "employee_finder_base", "loginevent_finder", "loginevent_finder_base", "level_finder", "level_finder_base",
         "salary_finder", "salary_finder_base", "review_finder", "review_finder_base"]


@pytest.fixture(scope="module")
def finders():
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
    from level_finder import LevelFinder  # pyright: ignore[reportMissingImports]
    from loginevent_finder import LoginEventFinder  # pyright: ignore[reportMissingImports]
    from review_finder import ReviewFinder  # pyright: ignore[reportMissingImports]
    from salary_finder import SalaryFinder  # pyright: ignore[reportMissingImports]
    yield {"EmployeeFinder": EmployeeFinder(), "LevelFinder": LevelFinder(), "LoginEventFinder": LoginEventFinder(),
           "ReviewFinder": ReviewFinder(), "SalaryFinder": SalaryFinder()}

    if tmp in sys.path:
        sys.path.remove(tmp)
    for m in _MODS:
        sys.modules.pop(m, None)
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.fixture(scope="module")
def employee_finder(finders):
    return finders["EmployeeFinder"]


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


@pytest.mark.parametrize(
    "expectation", ORGCHART_SHIFT_FINDER_SPECS.expectations + EMPLOYEE_LOGIN_FINDER_SPECS.expectations,
    ids=lambda e: e.name
)
def test_orgchart_shift_and_login(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize("expectation", LOGIN_EVENT_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_login_event(expectation, finders):
    expectation.run(finders["LoginEventFinder"], backend="duckdb")


@pytest.mark.parametrize("expectation", ORGCHART_ERROR_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_orgchart_error(expectation, employee_finder):
    expectation.run(employee_finder, backend="duckdb")


@pytest.mark.parametrize("expectation", LOGIN_EVENT_ERROR_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_login_event_error(expectation, finders):
    expectation.run(finders["LoginEventFinder"], backend="duckdb")


@pytest.mark.parametrize("expectation", LEVEL_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_level(expectation, finders):
    expectation.run(finders["LevelFinder"], backend="duckdb")


@pytest.mark.parametrize("expectation", SALARY_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_salary(expectation, finders):
    expectation.run(finders["SalaryFinder"], backend="duckdb")


@pytest.mark.parametrize("expectation", REVIEW_FINDER_SPECS.expectations, ids=lambda e: e.name)
def test_review(expectation, finders):
    expectation.run(finders["ReviewFinder"], backend="duckdb")
