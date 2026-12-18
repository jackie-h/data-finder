"""
Runs BUSINESS_RANGE_RATE_FINDER_SPECS (a business date range) against the
DuckDB backend.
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
from model.relational import Database, Schema, Table
from datafinder_examples import example_path
from datafinder_examples_tests.suite_data import load_duckdb

from datafinder_examples_tests.error_specs import BUSINESS_RANGE_ERROR_FINDER_SPECS
from datafinder_examples_tests.business_range_specs import (
    BUSINESS_RANGE_RATE_FINDER_SPECS,
)

_MODS = ["rates", "rates.market", "rates.market.rate_finder",
         "rates.market.rate_finder_base"]


def _build_repo():
    repo = Database("rates_db", "duckdb://test.db")
    schema = Schema("mkt", repo)
    Table("rates", [
        ("code", "VARCHAR"), ("amount", "DOUBLE"),
        ("from_z", "DATE"), ("thru_z", "DATE"),
    ], schema)
    return repo


def _seed_db():
    conn = duckdb.connect("test.db")
    load_duckdb(conn, "business_range")
    conn.close()


@pytest.fixture(scope="module")
def rate_finder():
    QueryRunnerBase.clear()
    QueryRunnerBase.register(DuckDbConnect)
    tmp = tempfile.mkdtemp()
    for m in _MODS:
        sys.modules.pop(m, None)
    sys.path.insert(0, tmp)

    repo = _build_repo()
    mapping = load(str(example_path(BUSINESS_RANGE_RATE_FINDER_SPECS.mapping_file)), repo)
    generate(mapping, tmp)
    _seed_db()

    from rates.market.rate_finder import RateFinder  # pyright: ignore[reportMissingImports]
    yield RateFinder()

    if tmp in sys.path:
        sys.path.remove(tmp)
    for m in _MODS:
        sys.modules.pop(m, None)
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.parametrize(
    "expectation", BUSINESS_RANGE_RATE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_business_range(expectation, rate_finder):
    expectation.run(rate_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", BUSINESS_RANGE_ERROR_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_business_range_errors(expectation, rate_finder):
    expectation.run(rate_finder, backend="duckdb")
