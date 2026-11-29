"""
Runs TRADE_GROUP_BY_FINDER_SPECS (group_by average, group_by count per account)
against the DuckDB backend.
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

from datafinder_examples_tests.finance_group_by_specs import (
    TRADE_GROUP_BY_EXPRESSION_AGGREGATE_FINDER_SPECS,
    TRADE_GROUP_BY_FINDER_SPECS,
    TRADE_GROUP_BY_WINDOW_FINDER_SPECS,
)

_MODS = [
    "finance", "finance.reference_data", "finance.trade",
    "finance.reference_data.account_finder", "finance.reference_data.account_finder_base",
    "finance.reference_data.branch_finder", "finance.reference_data.branch_finder_base",
    "finance.reference_data.instrument_finder", "finance.reference_data.instrument_finder_base",
    "finance.trade.trade_finder", "finance.trade.trade_finder_base",
]


def _build_repo():
    repo = Database("finance_db", "duckdb://test.db")
    ref = Schema("ref_data", repo)
    trd = Schema("trading", repo)
    Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR"), ("BRANCH_ID", "INT"), ("DESK_ID", "INT"),
                             ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref)
    Table("branch", [("ID", "INT"), ("CITY", "VARCHAR")], ref)
    Table("desk", [("ID", "INT"), ("NAME", "VARCHAR")], ref)
    Table("price", [("SYM", "VARCHAR"), ("PRICE", "DOUBLE"),
                    ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref)
    Table("contractualposition", [("DATE", "DATE"), ("QUANTITY", "DOUBLE"), ("NPV", "DOUBLE"),
                                      ("ACCOUNT_ID", "INT"), ("in_z", "TIMESTAMP"),
                                      ("out_z", "TIMESTAMP")], trd)
    Table("financialmeasure", [("DATE", "DATE"), ("ACCOUNT_ID", "INT"), ("MEASURE_TYPE", "VARCHAR"),
                               ("MEASURE_VALUE", "DECIMAL(18,2)"), ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trd)
    Table("trades", [("sym", "VARCHAR"), ("price", "DOUBLE"),
                     ("is_settled", "BOOLEAN"), ("account_id", "INT"),
                     ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trd)
    return repo


def _seed_db():
    conn = duckdb.connect("test.db")
    load_duckdb(conn, "finance_group_by")
    conn.close()


@pytest.fixture(scope="module")
def trade_group_by_finder():
    QueryRunnerBase.clear()
    QueryRunnerBase.register(DuckDbConnect)
    tmp = tempfile.mkdtemp()
    for m in _MODS:
        sys.modules.pop(m, None)
    sys.path.insert(0, tmp)

    repo = _build_repo()
    mapping = load(str(example_path(TRADE_GROUP_BY_FINDER_SPECS.mapping_file)), repo)
    generate(mapping, tmp)
    _seed_db()

    from finance.trade.trade_finder import TradeFinder  # pyright: ignore[reportMissingImports]
    yield TradeFinder()

    if tmp in sys.path:
        sys.path.remove(tmp)
    for m in _MODS:
        sys.modules.pop(m, None)
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.parametrize(
    "expectation", TRADE_GROUP_BY_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_trade_group_by(expectation, trade_group_by_finder):
    expectation.run(trade_group_by_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", TRADE_GROUP_BY_WINDOW_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_trade_group_by_window(expectation, trade_group_by_finder):
    expectation.run(trade_group_by_finder, backend="duckdb")


@pytest.mark.parametrize(
    "expectation", TRADE_GROUP_BY_EXPRESSION_AGGREGATE_FINDER_SPECS.expectations, ids=lambda e: e.name
)
def test_trade_group_by_expression_aggregate(expectation, trade_group_by_finder):
    expectation.run(trade_group_by_finder, backend="duckdb")
