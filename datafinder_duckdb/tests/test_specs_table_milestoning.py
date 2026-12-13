"""
Runs TABLE_MILESTONING_QUOTE_FINDER_SPECS, TABLE_MILESTONING_RATE_FINDER_SPECS and TABLE_MILESTONING_FEE_FINDER_SPECS (a table that overrides parts of
its milestoning scheme) against the DuckDB backend.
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

from datafinder_examples_tests.table_milestoning_specs import (
    TABLE_MILESTONING_FEE_FINDER_SPECS,
    TABLE_MILESTONING_MAPPING,
    TABLE_MILESTONING_QUOTE_FINDER_SPECS,
    TABLE_MILESTONING_RATE_FINDER_SPECS,
)

_MODS = ["quotes", "quotes.market", "quotes.market.quote_finder", "quotes.market.quote_finder_base",
         "quotes.market.rate_finder", "quotes.market.rate_finder_base",
         "quotes.market.fee_finder", "quotes.market.fee_finder_base"]


def _build_repo():
    repo = Database("markets_db", "duckdb://test.db")
    schema = Schema("mkt", repo)
    Table("quotes", [
        ("code", "VARCHAR"), ("amount", "DOUBLE"),
        ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP"), ("from_z", "DATE"), ("thru_z", "DATE"),
    ], schema)
    Table("rates", [
        ("code", "VARCHAR"), ("rate", "DOUBLE"),
        ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP"), ("valid_from", "DATE"), ("valid_to", "DATE"),
    ], schema)
    Table("fees", [
        ("code", "VARCHAR"), ("amount", "DOUBLE"),
        ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP"), ("fee_date", "DATE"),
    ], schema)
    return repo


def _seed_db():
    conn = duckdb.connect("test.db")
    load_duckdb(conn, "table_milestoning")
    conn.close()


@pytest.fixture(scope="module")
def finders():
    QueryRunnerBase.clear()
    QueryRunnerBase.register(DuckDbConnect)
    tmp = tempfile.mkdtemp()
    for m in _MODS:
        sys.modules.pop(m, None)
    sys.path.insert(0, tmp)

    mapping = load(str(example_path(TABLE_MILESTONING_MAPPING)), _build_repo())
    generate(mapping, tmp)
    _seed_db()

    from quotes.market.quote_finder import QuoteFinder  # pyright: ignore[reportMissingImports]
    from quotes.market.rate_finder import RateFinder  # pyright: ignore[reportMissingImports]
    from quotes.market.fee_finder import FeeFinder  # pyright: ignore[reportMissingImports]
    yield {"QuoteFinder": QuoteFinder(), "RateFinder": RateFinder(), "FeeFinder": FeeFinder()}

    if tmp in sys.path:
        sys.path.remove(tmp)
    for m in _MODS:
        sys.modules.pop(m, None)
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.parametrize(
    "expectation", TABLE_MILESTONING_QUOTE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_a_table_that_names_its_scheme(expectation, finders):
    expectation.run(finders["QuoteFinder"], backend="duckdb")


@pytest.mark.parametrize(
    "expectation", TABLE_MILESTONING_RATE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_a_table_with_a_business_infinity_of_its_own(expectation, finders):
    expectation.run(finders["RateFinder"], backend="duckdb")


@pytest.mark.parametrize(
    "expectation", TABLE_MILESTONING_FEE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_a_table_with_a_business_date(expectation, finders):
    expectation.run(finders["FeeFinder"], backend="duckdb")
