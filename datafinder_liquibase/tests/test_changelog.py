"""Tests of changelog.py."""
import re

import duckdb
import pytest

from datafinder import FinderResult
from datafinder.typed_attributes import StringAttribute
from datafinder_liquibase import to_liquibase_changelog, to_liquibase_changeset, to_liquibase_master_changelog, write_changelog
from model.milestoning import MilestonedTable, ProcessingTemporalColumns
from model.relational import Column, JoinKind, JoinOperation, JoinTreeNodeOperation, NoOperation, Table as _OwnerTable


# --- from test_changelog.py

_OWNER_VT_TRADES = _OwnerTable('vt.trades', [])


def _view(name: str = "trades_v", schema: str = "reporting", symbol: str = "AAPL"):
    table = MilestonedTable("vt.trades", [], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"),
                                                                       Column("out_z", "TIMESTAMP")))
    sym = StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_VT_TRADES)
    return FinderResult(None, None, [sym], table, sym.eq(symbol)).to_view(name, schema)


def test_changeset_is_formatted_sql_with_rollback():
    assert to_liquibase_changeset(_view(), author="jackie", dialect="databricks") == (
        "--changeset jackie:reporting.trades_v runOnChange:true splitStatements:false\n"
        "CREATE OR REPLACE VIEW reporting.trades_v AS SELECT t0.sym AS `symbol`, t0.in_z AS `in_z`, "
        "t0.out_z AS `out_z` FROM vt.trades AS t0 WHERE t0.sym = 'AAPL'\n"
        "--rollback DROP VIEW IF EXISTS reporting.trades_v\n")


def test_changeset_id_override():
    assert "--changeset jackie:trades-1 " in to_liquibase_changeset(_view(), "jackie", changeset_id="trades-1")


def test_changelog_has_header_and_one_changeset_per_view():
    changelog = to_liquibase_changelog([_view("a"), _view("b")], author="jackie", dialect="databricks")
    assert changelog.startswith("--liquibase formatted sql\n\n--changeset jackie:reporting.a ")
    assert changelog.count("--changeset ") == 2
    assert changelog.count("--rollback ") == 2


def test_duplicate_views_rejected():
    with pytest.raises(ValueError, match="more than once"):
        to_liquibase_changelog([_view("a"), _view("A")], author="jackie")


@pytest.mark.parametrize("author", ["", "has space", "a:b", "x\n--changeset evil:1"])
def test_author_must_be_a_plain_token(author):
    with pytest.raises(ValueError, match="Changeset author"):
        to_liquibase_changeset(_view(), author=author)


def test_write_changelog_and_master(tmp_path):
    path = write_changelog([_view()], tmp_path / "db" / "views.sql", author="jackie", dialect="databricks")
    assert path.read_text().startswith("--liquibase formatted sql")
    assert to_liquibase_master_changelog(["views.sql"]) == (
        "databaseChangeLog:\n  - include:\n      file: views.sql\n      relativeToChangelogFile: true\n")


# --- from test_changelog_duckdb.py
# Apply a generated Liquibase changelog to a real (file-backed) DuckDB database and query the view.

_OWNER_VT_ACCOUNT = _OwnerTable('vt.account', [])


_OPEN = "9999-12-31 23:59:59"


def _trade_account_view():
    def milestoning():
        return ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"))

    trades = MilestonedTable("vt.trades", [], milestoning())
    account = MilestonedTable("vt.account", [], milestoning())
    join = JoinOperation.on_keys("Account", account, Column("account_id", "INT", _OWNER_VT_TRADES),
                         Column("id", "INT", _OWNER_VT_ACCOUNT), JoinKind.LEFT)
    node = JoinTreeNodeOperation(join, None)
    symbol = StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_VT_TRADES)
    account_name = StringAttribute("Account Name", "name", "VARCHAR", _OWNER_VT_ACCOUNT, node)
    return FinderResult(None, None, [account_name, symbol], trades, NoOperation()).to_view("trade_account", "reporting")


def _changeset_statements(changelog: str) -> list[str]:
    """What Liquibase would run: the body of each changeset, without comment lines such as --rollback."""
    bodies = re.split(r"^--changeset .*$", changelog, flags=re.MULTILINE)[1:]
    return ["\n".join(l for l in body.splitlines() if l.strip() and not l.startswith("--")) for body in bodies]


@pytest.fixture
def db_path(tmp_path):
    path = str(tmp_path / "local.duckdb")
    con = duckdb.connect(path)
    con.execute("CREATE SCHEMA vt")
    con.execute("CREATE SCHEMA reporting")
    con.execute("CREATE TABLE vt.trades (sym VARCHAR, account_id INT, in_z TIMESTAMP, out_z TIMESTAMP)")
    con.execute("CREATE TABLE vt.account (id INT, name VARCHAR, in_z TIMESTAMP, out_z TIMESTAMP)")
    con.execute(f"INSERT INTO vt.account VALUES (1, 'Acme Old', '2020-01-01', '2022-01-01'), "
                f"(1, 'Acme New', '2022-01-01', '{_OPEN}')")
    con.execute(f"INSERT INTO vt.trades VALUES ('AAPL', 1, '2021-06-01', '{_OPEN}'), "
                f"('GOOG', 1, '2023-01-01', '{_OPEN}')")
    con.close()
    return path


def test_generated_changelog_creates_a_working_view_on_duckdb(tmp_path, db_path):
    changelog = write_changelog([_trade_account_view()], tmp_path / "views.sql", author="jackie").read_text()

    con = duckdb.connect(db_path)
    for statement in _changeset_statements(changelog):
        con.execute(statement)
    con.close()

    # a fresh connection sees the persisted view
    con = duckdb.connect(db_path)
    rows = con.execute("SELECT symbol, account_name FROM reporting.trade_account ORDER BY symbol").fetchall()
    assert rows == [("AAPL", "Acme Old"), ("GOOG", "Acme New")]
    assert [c[0] for c in con.execute("DESCRIBE reporting.trade_account").fetchall()] == \
        ["account_name", "symbol", "in_z", "out_z"]


def test_changeset_is_rerunnable_and_rollback_drops_the_view(tmp_path, db_path):
    changelog = write_changelog([_trade_account_view()], tmp_path / "views.sql", author="jackie").read_text()
    con = duckdb.connect(db_path)
    (statement,) = _changeset_statements(changelog)
    con.execute(statement)
    con.execute(statement)  # runOnChange redeploys over the existing view

    rollback = re.search(r"^--rollback (.*)$", changelog, flags=re.MULTILINE)
    assert rollback is not None
    con.execute(rollback.group(1))
    with pytest.raises(duckdb.CatalogException):
        con.execute("SELECT * FROM reporting.trade_account")
