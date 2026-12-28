"""Tests of duckdb_engine.py."""
import datetime

import duckdb
import numpy as np
import pandas as pd
import pytest
from numpy.testing import assert_array_equal

from datafinder import (
    BooleanAttribute, DoubleAttribute, IntegerAttribute, MappingRuntime, Session, StringAttribute, build_query_specification, only_runner,
)
from datafinder_duckdb.duckdb_engine import DuckDbEngine
from datafinder_examples_tests.spec import TestExpectation
from example import queries
from mappings import generate_mappings
from model.milestoning import MilestonedTable, ProcessingTemporalColumns
from model.relational import Alias, Column, JoinKind, JoinOperation, JoinTreeNodeOperation, NoOperation, Table, Table as _OwnerTable
from model.view import View
from setup_test_data import setup_duckdb


# --- from test_duckdb_engine.py

_OWNER_VT_ACCOUNT = _OwnerTable('vt.account', [])


_OWNER_VT_TRADES = _OwnerTable('vt.trades', [])


_OWNER_WIDGETS = _OwnerTable('widgets', [])


_BUSINESS_DATE = datetime.date(2024, 1, 1)


_PROCESSING_DATETIME = datetime.datetime(2024, 1, 1, 0, 0, 0)


class TestDuckDbTimeout:
    """DuckDbEngine.select() only builds the (unexecuted) DuckDB relation — the timeout can
    only fire once something actually materializes it, via to_pandas() or to_numpy()."""

    def _output(self, monkeypatch):

        monkeypatch.setattr(DuckDbEngine, 'sql', lambda *a, **kw: "SELECT sum(i) FROM range(1000000000) t(i)")
        return DuckDbEngine(duckdb.connect(':memory:')).select(
            build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, [], Table("t", []), NoOperation()), timeout_ms=1)

    def test_select_itself_does_not_execute_or_raise(self, monkeypatch):
        self._output(monkeypatch)

    def test_to_pandas_raises_timeout_error(self, monkeypatch):
        with pytest.raises(TimeoutError, match="1ms"):
            self._output(monkeypatch).to_pandas()

    def test_to_numpy_raises_timeout_error(self, monkeypatch):
        with pytest.raises(TimeoutError, match="1ms"):
            self._output(monkeypatch).to_numpy()


class TestDuckDbOutputTypes:
    """Verify DuckDbOutput.to_pandas()/to_numpy() carry correct per-column types, and that
    to_numpy() alone never builds a pandas DataFrame."""

    @pytest.fixture
    def con(self) -> DuckDbEngine:
        conn = duckdb.connect(':memory:')
        conn.execute(
            "CREATE TABLE widgets (name VARCHAR, quantity INTEGER, price DOUBLE, active BOOLEAN)"
        )
        conn.execute("INSERT INTO widgets VALUES ('Widget', 10, 4.5, true)")
        return DuckDbEngine(conn)

    def _columns(self):
        table = Table("widgets", [])
        columns = [
            StringAttribute("Name", "name", "VARCHAR", _OWNER_WIDGETS),
            IntegerAttribute("Quantity", "quantity", "INTEGER", _OWNER_WIDGETS),
            DoubleAttribute("Price", "price", "DOUBLE", _OWNER_WIDGETS),
            BooleanAttribute("Active", "active", "BOOLEAN", _OWNER_WIDGETS),
        ]
        return table, columns

    def test_pandas_dtypes_are_nullable_and_correct(self, con):
        table, columns = self._columns()
        df = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())).to_pandas()
        assert list(df.columns) == ["Name", "Quantity", "Price", "Active"]
        assert str(df["Name"].dtype) == "string[pyarrow]"
        assert str(df["Quantity"].dtype) == "int32[pyarrow]"
        assert str(df["Price"].dtype) == "double[pyarrow]"
        assert str(df["Active"].dtype) == "bool[pyarrow]"

    def test_numpy_cell_types_match_model_types(self, con):
        table, columns = self._columns()
        row = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())).to_numpy()[0]
        name, quantity, price, active = row
        assert isinstance(name, str) and name == "Widget"
        assert isinstance(quantity, (int, np.integer)) and quantity == 10
        assert isinstance(price, (float, np.floating)) and price == 4.5
        assert isinstance(active, (bool, np.bool_)) and active is True

    def test_to_numpy_alone_never_builds_a_pandas_dataframe(self, con):
        table, columns = self._columns()
        output = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation()))
        output.to_numpy()
        assert output._DuckDbOutput__arrow is not None

    def test_null_value_is_pd_na_in_both_pandas_and_numpy(self, con):
        import pandas as pd
        con.connection.execute("INSERT INTO widgets VALUES (NULL, NULL, NULL, NULL)")
        table, columns = self._columns()
        output = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation()))
        df = output.to_pandas()
        assert df["Quantity"].iloc[1] is pd.NA
        arr = output.to_numpy()
        assert arr[1][1] is pd.NA


class TestDuckDbSelectView:
    """A view is created on the backend and its rows read back, through the same expectation type as any query."""

    @pytest.fixture
    def engine(self) -> DuckDbEngine:
        return DuckDbEngine(duckdb.connect(':memory:'))

    @pytest.fixture
    def view(self, engine) -> View:
        conn = engine.connection
        for statement in [
            "CREATE SCHEMA vt",
            "CREATE TABLE vt.trades (sym VARCHAR, account_id INT, in_z TIMESTAMP, out_z TIMESTAMP)",
            "CREATE TABLE vt.account (id INT, name VARCHAR, in_z TIMESTAMP, out_z TIMESTAMP)",
            "INSERT INTO vt.account VALUES (1, 'Acme Old', '2020-01-01', '2022-01-01'), "
            "(1, 'Acme New', '2022-01-01', '9999-12-31')",
            "INSERT INTO vt.trades VALUES ('AAPL', 1, '2020-06-01', '9999-12-31'), "
            "('IBM', 1, '2023-01-01', '9999-12-31')",
        ]:
            conn.execute(statement)

        def milestoning():
            return ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"))

        join = JoinOperation.on_keys("Account", MilestonedTable("vt.account", [], milestoning()),
                             Column("account_id", "INT", _OWNER_VT_TRADES), Column("id", "INT", _OWNER_VT_ACCOUNT), JoinKind.LEFT)
        node = JoinTreeNodeOperation(join)
        return View("trade_account", "reporting", MilestonedTable("vt.trades", [], milestoning()),
                    [Alias(StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_VT_TRADES), "symbol"),
                     Alias(StringAttribute("Account Name", "name", "VARCHAR", _OWNER_VT_ACCOUNT, node), "account_name")])

    def test_select_view_reads_the_rows_of_a_view_that_was_created(self, engine, view):
        engine.create_or_replace(view)
        df = engine.select_view(view).to_pandas()
        assert list(df.columns) == ["symbol", "account_name", "in_z", "out_z"]
        assert df[["symbol", "account_name"]].values.tolist() == [["AAPL", "Acme Old"], ["IBM", "Acme New"]]

    def test_select_view_does_not_create_the_view(self, engine, view):
        with pytest.raises(duckdb.CatalogException):
            engine.select_view(view).to_pandas()

    def test_rows_can_be_ordered_by_view_columns(self, engine, view):
        engine.create_or_replace(view)
        df = engine.select_view(view, order_by=["account_name", "symbol"]).to_pandas()
        assert df["symbol"].tolist() == ["IBM", "AAPL"] and df["account_name"].tolist() == ["Acme New", "Acme Old"]

    def test_creating_the_same_view_twice_replaces_it(self, engine, view):
        engine.create_or_replace(view)
        engine.create_or_replace(view)
        assert len(engine.select_view(view).to_pandas()) == 2

    def test_a_view_works_in_the_existing_test_expectation(self, engine, view):
        with Session(MappingRuntime("local", "Finance Mapping", engine)):
            TestExpectation(
                name="each_trade_sees_the_account_applicable_at_its_time",
                query=lambda _: view,
                expected_columns=["symbol", "account_name", "in_z", "out_z"],
                expected_result=np.array([
                    ["AAPL", "Acme Old", datetime.datetime(2020, 6, 1), datetime.datetime(9999, 12, 31)],
                    ["IBM", "Acme New", datetime.datetime(2023, 1, 1), datetime.datetime(9999, 12, 31)],
                ], dtype=object),
                expected_sql={"duckdb": "t1.in_z <= t0.in_z"},
                unexpected_sql={"duckdb": "GREATEST"},
            ).run(None, backend="duckdb")


# --- from test_datafinder_duckdb.py

class TestDataFinderDuckDb:

    def setup(self):
        # Run the queries on DuckDB, in the file the test data is made in
        self.session = Session(MappingRuntime("duckdb", "Test Mapping 1", DuckDbEngine("test.db")))
        generate_mappings()
        setup_duckdb()

    def teardown_method(self):
        self.session.close()

    def test_queries(self):
        self.setup()
        # Import after generation, so we get the latest version
        from trade_finder import TradeFinder
        tf = TradeFinder()
        queries.find_trades(tf)
        from account_finder import AccountFinder
        af = AccountFinder()
        np_accts = af \
            .find_all([af.id_(), af.name()], af.id_().eq(211978)) \
            .to_numpy()
        print(np_accts)
        assert_array_equal(np_accts, np.array([[211978, 'Trading Account 1']],dtype=object))


        trades_with_account = tf.find_all(datetime.date.today(), datetime.datetime.now(),
                                          [tf.account().name(), tf.symbol(),
                                           tf.price()],
                                          tf.symbol().eq("AAPL"))
        np_trades = trades_with_account.to_numpy()
        print(np_trades)
        assert_array_equal(np_trades, np.array([['Trading Account 1', 'AAPL', 84.11]], dtype=object))


# --- from test_duckdb_output_types.py
# Verify DuckDbOutput.to_pandas()/to_numpy() carry correct column names and correct, nullable
# per-column types (Arrow-backed dtypes), rather than an unnamed frame with pandas' best-guess
# dtypes from raw row tuples.

_OWNER_TYPE_CHECK_WIDGETS = _OwnerTable('type_check.widgets', [])


@pytest.fixture
def con():
    conn = duckdb.connect("test.db")
    conn.execute("DROP SCHEMA IF EXISTS type_check CASCADE")
    conn.execute("CREATE SCHEMA type_check")
    conn.execute(
        "CREATE TABLE type_check.widgets (name VARCHAR, quantity INTEGER, price DOUBLE, active BOOLEAN)"
    )
    conn.execute("INSERT INTO type_check.widgets VALUES ('Widget', 10, 4.5, true)")
    conn.close()
    engine = DuckDbEngine("test.db")
    yield engine
    engine.close()
    conn2 = duckdb.connect("test.db")
    conn2.execute("DROP SCHEMA IF EXISTS type_check CASCADE")
    conn2.close()


def _columns():
    table = Table("type_check.widgets", [])
    name_attr = StringAttribute("Name", "name", "VARCHAR", _OWNER_TYPE_CHECK_WIDGETS)
    qty_attr = IntegerAttribute("Quantity", "quantity", "INTEGER", _OWNER_TYPE_CHECK_WIDGETS)
    price_attr = DoubleAttribute("Price", "price", "DOUBLE", _OWNER_TYPE_CHECK_WIDGETS)
    active_attr = BooleanAttribute("Active", "active", "BOOLEAN", _OWNER_TYPE_CHECK_WIDGETS)
    return table, [name_attr, qty_attr, price_attr, active_attr]


class TestDuckDbOutputTypes_duckdb_output_types:

    def test_pandas_column_names_match_display_names(self, con):
        table, columns = _columns()
        df = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())).to_pandas()
        assert list(df.columns) == ["Name", "Quantity", "Price", "Active"]

    def test_pandas_dtypes_are_nullable_and_correct(self, con):
        table, columns = _columns()
        df = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())).to_pandas()
        assert str(df["Name"].dtype) == "string[pyarrow]"
        assert str(df["Quantity"].dtype) == "int32[pyarrow]"
        assert str(df["Price"].dtype) == "double[pyarrow]"
        assert str(df["Active"].dtype) == "bool[pyarrow]"

    def test_numpy_cell_types_match_model_types(self, con):
        table, columns = _columns()
        row = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())).to_numpy()[0]
        name, quantity, price, active = row
        assert isinstance(name, str) and name == "Widget"
        assert isinstance(quantity, (int, np.integer)) and quantity == 10
        assert isinstance(price, (float, np.floating)) and price == 4.5
        assert isinstance(active, (bool, np.bool_)) and active is True

    def test_null_value_is_pd_na_in_both_pandas_and_numpy(self, con):
        conn = duckdb.connect("test.db")
        conn.execute("INSERT INTO type_check.widgets VALUES (NULL, NULL, NULL, NULL)")
        conn.close()
        table, columns = _columns()
        output = con.select(build_query_specification(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation()))
        df = output.to_pandas()
        assert df["Quantity"].iloc[1] is pd.NA
        arr = output.to_numpy()
        assert arr[1][1] is pd.NA


# --- a view made over the finance tables ---

@pytest.fixture(scope="module")
def trade_finder():
    from duckdb_harness import finders_of
    with finders_of("finance_mapping.md", "finance", ["TradeFinder"]) as found:
        yield found["TradeFinder"]


def test_trade_view_is_created_in_the_database(trade_finder):
    """The view outlives the call that created it, which is what deploying it relies on."""
    tf = trade_finder
    only_runner().create_or_replace(tf.find_all(None, None, [tf.symbol()]).to_view("trade_symbols", "reporting"))
    conn = duckdb.connect("test.db")
    try:
        assert conn.execute("SELECT symbol FROM reporting.trade_symbols ORDER BY symbol").fetchall() == \
            [("AAPL",), ("GOOG",), ("MSFT",)]
    finally:
        conn.close()


def test_trade_view_rows_do_not_change_when_reference_data_changes(trade_finder):
    """Reference data moves on and a new version of a trade is recorded: the existing rows stay as they were,
    and only the new trade version sees the new account."""
    from duckdb_harness import seed
    tf = trade_finder

    def rows():
        view = tf.find_all(None, None, [tf.symbol(), tf.account().name()]).to_view("trade_account", "reporting")
        runner = only_runner()
        runner.create_or_replace(view)
        df = runner.select_view(view, ["symbol", "in_z"]).to_pandas()
        return [(r.symbol, None if pd.isna(r.account_name) else r.account_name, r.in_z) for r in df.itertuples()]

    before = rows()
    conn = duckdb.connect("test.db")
    try:
        conn.execute("UPDATE ref_data.account_master SET out_z = '2024-02-01' WHERE ACCT_NAME = 'Acme Corp'")
        conn.execute("INSERT INTO ref_data.account_master VALUES (1, 'Acme Newest', 11, 1, '2024-02-01', '9999-12-31 23:59:59')")
        conn.execute("UPDATE trading.trades SET out_z = '2024-07-01' WHERE sym = 'MSFT'")
        conn.execute("INSERT INTO trading.trades VALUES ('MSFT', 310.0, true, 2, '2024-07-01', '9999-12-31 23:59:59')")
        conn.close()
        after = rows()
    finally:
        seed("finance")

    assert before == [row for row in after if row[2] < datetime.datetime(2024, 7, 1)]
    assert after[-1][:2] == ("MSFT", "Beta Inc")


class TestDuckDbEngineFromUrl:
    """The engine of a ``duckdb://`` URL, which a ``MappingRuntime`` makes: it opens its database when a query first runs and closes it with the runtime."""

    def test_a_file_url_opens_the_file_when_a_query_first_runs_and_the_tables_stay_in_it(self, tmp_path):
        from datafinder import MappingRuntime
        from datafinder_duckdb.duckdb_engine import DuckDbEngine
        path = tmp_path / "engine.db"
        runtime = MappingRuntime("local", "Finance Mapping", f"duckdb://{path}")
        engine = runtime.only_runner()
        assert isinstance(engine, DuckDbEngine) and not path.exists()
        engine.execute_ddl(["CREATE SCHEMA s", "CREATE TABLE s.t AS SELECT 7 AS x"])
        assert path.exists()
        runtime.close()
        assert MappingRuntime("again", "Finance Mapping", f"duckdb://{path}").only_runner().connection.execute("SELECT x FROM s.t").fetchall() == [(7,)]

    def test_a_connection_that_was_given_is_not_closed_with_the_engine(self):
        from datafinder_duckdb.duckdb_engine import DuckDbEngine
        given = duckdb.connect(":memory:")
        engine = DuckDbEngine(given)
        engine.execute_ddl(["CREATE TABLE t AS SELECT 1 AS x"])
        engine.close()
        assert given.execute("SELECT x FROM t").fetchall() == [(1,)]
        given.close()
