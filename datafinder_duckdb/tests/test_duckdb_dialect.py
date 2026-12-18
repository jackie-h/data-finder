from model.relational import JoinKind
"""What a view does that no finder query shows: it keeps the version of the account it was created with when the
reference data later changes, a select on the same joins in between does not change its SQL, and its Databricks spelling.
What a view selects, filters, groups and numbers is specced in finance_specs (TRADE_VIEW_FINDER_SPECS).

A View rendered as CREATE VIEW DDL and created in DuckDB.

Trade (milestoned) -> Account (milestoned) -> Branch (not milestoned), built by hand the way the generated
finders build them. Account 1 has two versions that point at different branches.
"""
import datetime

import duckdb
import pytest

from datafinder import to_sql
from datafinder.sql_generator import view_sql_to_string
from datafinder_duckdb.duckdb_dialect import DuckDBDialect
from datafinder_databricks.databricks_engine import DatabricksDialect
from datafinder.typed_attributes import StringAttribute, FloatAttribute
from model.milestoning import MilestonedTable, ProcessingTemporalColumns
from model.relational import Column, Table, Alias, JoinOperation, JoinTreeNodeOperation, NoOperation, \
    AggregateOperation, AggregateOperator, WindowFunction, WindowFunctionOperation, WindowSpecification
from model.view import View
from model.relational import Table as _OwnerTable
_OWNER_VT_ACCOUNT = _OwnerTable('vt.account', [])
_OWNER_VT_BRANCH = _OwnerTable('vt.branch', [])
_OWNER_VT_TRADES = _OwnerTable('vt.trades', [])

_OPEN = "9999-12-31 23:59:59"


@pytest.fixture
def con():
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA vt")
    conn.execute("CREATE SCHEMA reporting")
    conn.execute("CREATE TABLE vt.trades (sym VARCHAR, price DOUBLE, account_id INT, in_z TIMESTAMP, out_z TIMESTAMP)")
    conn.execute("CREATE TABLE vt.account (id INT, name VARCHAR, branch_id INT, in_z TIMESTAMP, out_z TIMESTAMP)")
    conn.execute("CREATE TABLE vt.branch (id INT, city VARCHAR)")
    conn.execute("INSERT INTO vt.branch VALUES (10, 'London'), (11, 'Paris')")
    conn.execute(f"INSERT INTO vt.account VALUES (1, 'Acme Old', 10, '2020-01-01', '2022-01-01'), "
                 f"(1, 'Acme New', 11, '2022-01-01', '{_OPEN}')")
    conn.execute(f"INSERT INTO vt.trades VALUES "
                 f"('AAPL', 10.0, 1, '2020-06-01', '{_OPEN}'), "
                 f"('GOOG', 20.0, 1, '2020-06-01', '{_OPEN}'), "
                 f"('IBM', 5.0, 1, '2023-01-01', '{_OPEN}')")
    return conn


def _milestoning():
    return ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"))


class _Model:
    """The tables, joins and attributes shared by the view and the selects in a test."""

    def __init__(self):
        self.trades = MilestonedTable("vt.trades", [], _milestoning())
        account_join = JoinOperation.on_keys("Account", MilestonedTable("vt.account", [], _milestoning()),
                                     Column("account_id", "INT", _OWNER_VT_TRADES), Column("id", "INT", _OWNER_VT_ACCOUNT), JoinKind.LEFT)
        account_node = JoinTreeNodeOperation(account_join)
        branch_join = JoinOperation.on_keys("Branch", Table("vt.branch", []), Column("branch_id", "INT", _OWNER_VT_ACCOUNT),
                                    Column("id", "INT", _OWNER_VT_BRANCH), JoinKind.LEFT)
        branch_node = JoinTreeNodeOperation(branch_join, account_node)
        self.symbol = StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_VT_TRADES)
        self.price = FloatAttribute("Price", "price", "DOUBLE", _OWNER_VT_TRADES)
        self.account_name = StringAttribute("Account Name", "name", "VARCHAR", _OWNER_VT_ACCOUNT, account_node)
        self.city = StringAttribute("Branch City", "city", "VARCHAR", _OWNER_VT_BRANCH, branch_node)


def _rows(con, sql):
    return con.execute(sql).fetchall()


def test_view_does_not_change_when_reference_data_changes(con):
    m = _Model()
    view = View("trade_account", "reporting", m.trades,
                [Alias(m.symbol, "symbol"), Alias(m.account_name, "account_name")])
    con.execute(view_sql_to_string(view, DuckDBDialect))
    query = "SELECT symbol, account_name FROM reporting.trade_account ORDER BY symbol, in_z"
    before = _rows(con, query)

    con.execute("UPDATE vt.account SET out_z = '2024-01-01' WHERE name = 'Acme New'")
    con.execute(f"INSERT INTO vt.account VALUES (1, 'Acme Newest', 11, '2024-01-01', '{_OPEN}')")
    assert _rows(con, query) == before


def test_rendering_is_not_affected_by_selects_run_on_the_same_joins_in_between(con):
    m = _Model()
    view = View("trade_account", "reporting", m.trades,
                [Alias(m.symbol, "symbol"), Alias(m.account_name, "account_name")])
    first = view_sql_to_string(view)
    # a select over the same shared join nodes leaves its own date on the Account join
    to_sql(None, datetime.datetime(2021, 6, 1, 12), [m.symbol, m.account_name], m.trades, NoOperation())
    assert view_sql_to_string(view) == first


def test_databricks_dialect():
    m = _Model()
    view = View("trade_account", "reporting", m.trades,
                [Alias(m.symbol, "symbol"), Alias(m.account_name, "account_name")])
    sql = view_sql_to_string(view, dialect=DatabricksDialect)
    assert sql.startswith("CREATE OR REPLACE VIEW reporting.trade_account AS SELECT")
    assert "`account_name`" in sql
