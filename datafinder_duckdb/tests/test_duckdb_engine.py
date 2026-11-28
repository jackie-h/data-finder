import datetime
import duckdb
import numpy as np
import pytest

from datafinder import QueryRunnerBase, ViewResult
from datafinder.typed_attributes import StringAttribute, IntegerAttribute, DoubleAttribute, BooleanAttribute
from datafinder_examples_tests.spec import TestExpectation
from datafinder_duckdb.duckdb_engine import DuckDbConnect
from model.milestoning import MilestonedTable, ProcessingTemporalColumns
from model.relational import Alias, Column, JoinOperation, JoinTreeNodeOperation, NoOperation, Table, JoinKind
from model.view import View
from model.relational import Table as _OwnerTable
_OWNER_VT_ACCOUNT = _OwnerTable('vt.account', [])
_OWNER_VT_TRADES = _OwnerTable('vt.trades', [])
_OWNER_WIDGETS = _OwnerTable('widgets', [])

_BUSINESS_DATE = datetime.date(2024, 1, 1)
_PROCESSING_DATETIME = datetime.datetime(2024, 1, 1, 0, 0, 0)


class TestDuckDbEngine:

    def test_initialization(self):
        QueryRunnerBase.clear()
        QueryRunnerBase.register(DuckDbConnect)
        out = QueryRunnerBase.get_runner()
        assert out == DuckDbConnect


class TestDuckDbTimeout:
    """DuckDbConnect.select() only builds the (unexecuted) DuckDB relation — the timeout can
    only fire once something actually materializes it, via to_pandas() or to_numpy()."""

    def _output(self, monkeypatch):
        import datafinder_duckdb.duckdb_engine as engine_module

        conn = duckdb.connect(':memory:')
        monkeypatch.setattr(engine_module, '_connect', lambda: conn)
        monkeypatch.setattr(engine_module, 'to_sql',
                            lambda *a, **kw: "SELECT sum(i) FROM range(1000000000) t(i)")
        return DuckDbConnect.select(
            _BUSINESS_DATE, _PROCESSING_DATETIME, [], Table("t", []), NoOperation(), timeout_ms=1)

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
    def con(self, monkeypatch) -> duckdb.DuckDBPyConnection:
        import datafinder_duckdb.duckdb_engine as engine_module
        conn = duckdb.connect(':memory:')
        conn.execute(
            "CREATE TABLE widgets (name VARCHAR, quantity INTEGER, price DOUBLE, active BOOLEAN)"
        )
        conn.execute("INSERT INTO widgets VALUES ('Widget', 10, 4.5, true)")
        monkeypatch.setattr(engine_module, '_connect', lambda: conn)
        return conn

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
        df = DuckDbConnect.select(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation()).to_pandas()
        assert list(df.columns) == ["Name", "Quantity", "Price", "Active"]
        assert str(df["Name"].dtype) == "string[pyarrow]"
        assert str(df["Quantity"].dtype) == "int32[pyarrow]"
        assert str(df["Price"].dtype) == "double[pyarrow]"
        assert str(df["Active"].dtype) == "bool[pyarrow]"

    def test_numpy_cell_types_match_model_types(self, con):
        table, columns = self._columns()
        row = DuckDbConnect.select(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation()).to_numpy()[0]
        name, quantity, price, active = row
        assert isinstance(name, str) and name == "Widget"
        assert isinstance(quantity, (int, np.integer)) and quantity == 10
        assert isinstance(price, (float, np.floating)) and price == 4.5
        assert isinstance(active, (bool, np.bool_)) and active is True

    def test_to_numpy_alone_never_builds_a_pandas_dataframe(self, con):
        table, columns = self._columns()
        output = DuckDbConnect.select(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())
        output.to_numpy()
        assert output._DuckDbOutput__arrow is not None  # pyright: ignore[reportAttributeAccessIssue]

    def test_null_value_is_pd_na_in_both_pandas_and_numpy(self, con):
        import pandas as pd
        con.execute("INSERT INTO widgets VALUES (NULL, NULL, NULL, NULL)")
        table, columns = self._columns()
        output = DuckDbConnect.select(_BUSINESS_DATE, _PROCESSING_DATETIME, columns, table, NoOperation())
        df = output.to_pandas()
        assert df["Quantity"].iloc[1] is pd.NA
        arr = output.to_numpy()
        assert arr[1][1] is pd.NA


class TestDuckDbSelectView:
    """A view is created on the backend and its rows read back, through the same expectation type as any query."""

    @pytest.fixture
    def view(self, monkeypatch) -> View:
        import datafinder_duckdb.duckdb_engine as engine_module
        conn = duckdb.connect(':memory:')
        monkeypatch.setattr(engine_module, '_connect', lambda: conn)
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

    def test_select_view_reads_the_rows_of_a_view_that_was_created(self, view):
        DuckDbConnect.create_view(view)
        df = DuckDbConnect.select_view(view).to_pandas()
        assert list(df.columns) == ["symbol", "account_name", "in_z", "out_z"]
        assert df[["symbol", "account_name"]].values.tolist() == [["AAPL", "Acme Old"], ["IBM", "Acme New"]]

    def test_select_view_does_not_create_the_view(self, view):
        with pytest.raises(duckdb.CatalogException):
            DuckDbConnect.select_view(view).to_pandas()

    def test_rows_can_be_ordered_by_view_columns(self, view):
        DuckDbConnect.create_view(view)
        df = DuckDbConnect.select_view(view, order_by=["account_name", "symbol"]).to_pandas()
        assert df["symbol"].tolist() == ["IBM", "AAPL"] and df["account_name"].tolist() == ["Acme New", "Acme Old"]

    def test_creating_the_same_view_twice_replaces_it(self, view):
        DuckDbConnect.create_view(view)
        DuckDbConnect.create_view(view)
        assert len(DuckDbConnect.select_view(view).to_pandas()) == 2

    def test_a_view_result_works_in_the_existing_test_expectation(self, view):
        QueryRunnerBase.clear()
        QueryRunnerBase.register(DuckDbConnect)
        TestExpectation(
            name="each_trade_sees_the_account_applicable_at_its_time",
            query=lambda _: ViewResult(view),
            expected_columns=["symbol", "account_name", "in_z", "out_z"],
            expected_result=np.array([
                ["AAPL", "Acme Old", datetime.datetime(2020, 6, 1), datetime.datetime(9999, 12, 31)],
                ["IBM", "Acme New", datetime.datetime(2023, 1, 1), datetime.datetime(9999, 12, 31)],
            ], dtype=object),
            expected_sql={"duckdb": "t1.in_z <= t0.in_z"},
            unexpected_sql={"duckdb": "GREATEST"},
        ).run(None, backend="duckdb")
