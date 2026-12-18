"""Tests of databricks_engine.py."""
import datetime

import numpy as np
import pandas as pd
import pytest

import pyarrow as pa
from datafinder import QueryRunnerBase, StringAttribute
from datafinder_databricks.databricks_engine import DatabricksConnect, DatabricksOutput
from model.relational import Column, NoOperation, Table, Table as _OwnerTable
from unittest.mock import MagicMock, patch


# --- from test_databricks_engine.py

_OWNER_ACCOUNTS = _OwnerTable('accounts', [])


def _make_table_and_attr():
    col = Column("NAME", "VARCHAR")
    table = Table("accounts", [col])
    attr = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_ACCOUNTS)
    return table, attr


class TestDatabricksConnectRegistryIntegration:
    """DatabricksConnect must work the same way every other QueryRunnerBase implementation
    does: registered as a class (QueryRunnerBase.register(DatabricksConnect)), with
    get_runner() calling .select() unbound on that class — proving it's genuinely usable
    through the registry, not just type-compatible with it."""

    def setup_method(self):
        DatabricksConnect._server_hostname = None
        DatabricksConnect._http_path = None
        DatabricksConnect._access_token = None
        QueryRunnerBase.clear()

    def test_select_without_configure_raises(self):
        table, attr = _make_table_and_attr()
        QueryRunnerBase.register(DatabricksConnect)
        with pytest.raises(RuntimeError, match="configure"):
            QueryRunnerBase.get_runner().select(None, None, [attr], table, NoOperation())

    @patch("databricks.sql.connect")
    def test_select_after_configure_returns_output(self, mock_connect):
        arrow_table = pa.table({"Name": ["Acme"]})
        mock_cursor = MagicMock()
        mock_cursor.fetchall_arrow.return_value = arrow_table
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        DatabricksConnect.configure("host", "path", "token")
        QueryRunnerBase.register(DatabricksConnect)

        table, attr = _make_table_and_attr()
        output = QueryRunnerBase.get_runner().select(None, None, [attr], table, NoOperation())
        df = output.to_pandas()
        assert list(df["Name"]) == ["Acme"]
        mock_connect.assert_called_once_with(server_hostname="host", http_path="path", access_token="token")


class TestTimeoutCancelsTheQuery:
    """A query that times out is cancelled on Databricks, and not only no longer waited for."""

    def _select(self, cursor, timeout_ms=50):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        table, attr = _make_table_and_attr()
        DatabricksConnect.configure("host", "path", "token")
        QueryRunnerBase.register(DatabricksConnect)
        with patch("databricks.sql.connect") as connect:
            connect.return_value.__enter__.return_value = conn
            return QueryRunnerBase.get_runner().select(None, None, [attr], table, NoOperation(), timeout_ms=timeout_ms)

    def test_a_query_that_times_out_is_cancelled(self):
        import threading
        import time
        cancelled = threading.Event()
        cursor = MagicMock()
        cursor.active_command_id = object()  # the server has taken the query
        cursor.execute.side_effect = lambda query: cancelled.wait(10)  # runs until it is cancelled
        cursor.cancel.side_effect = cancelled.set
        started = time.monotonic()
        with pytest.raises(TimeoutError, match="50ms"):
            self._select(cursor)
        assert cancelled.is_set() and cursor.cancel.called
        assert time.monotonic() - started < 5

    def test_the_cancel_waits_until_the_server_has_the_query(self):
        import threading
        cancelled = threading.Event()
        cursor = MagicMock()
        cursor.active_command_id = None  # a cancel now would do nothing, and be logged

        def execute(query):
            threading.Timer(0.2, lambda: setattr(cursor, "active_command_id", object())).start()
            cancelled.wait(10)

        cursor.execute.side_effect = execute
        cursor.cancel.side_effect = cancelled.set
        with pytest.raises(TimeoutError):
            self._select(cursor)
        assert cursor.cancel.call_count >= 1 and cancelled.is_set()

    def test_a_cancel_that_fails_does_not_hide_the_timeout(self):
        import threading
        finished = threading.Event()
        cursor = MagicMock()
        cursor.active_command_id = object()

        def cancel():
            finished.set()
            raise RuntimeError("the connection is gone")

        cursor.execute.side_effect = lambda query: finished.wait(10)
        cursor.cancel.side_effect = cancel
        with pytest.raises(TimeoutError):
            self._select(cursor)

    def test_a_query_that_finishes_in_time_is_not_cancelled(self):
        cursor = MagicMock()
        cursor.fetchall_arrow.return_value = pa.table({"Name": ["Acme"]})
        self._select(cursor, timeout_ms=60_000)
        cursor.cancel.assert_not_called()


# --- from test_databricks_output_types.py
# Verify DatabricksOutput.to_pandas()/to_numpy() carry correct, nullable per-column types
# (from the PyArrow Table returned by cursor.fetchall_arrow()) rather than letting a NULL
# silently upcast e.g. an integer column to float64 under plain pandas inference.

_TABLE = pa.table({
    "Name": pa.array(["Widget", "Gadget"], type=pa.string()),
    # A NULL quantity is what defeats plain pandas inference (upcasts the whole column to
    # float64 and turns 10 into 10.0) unless we use an Arrow-backed nullable dtype.
    "Quantity": pa.array([10, None], type=pa.int32()),
    "Price": pa.array([4.5, 2.0], type=pa.float64()),
    "Active": pa.array([True, False], type=pa.bool_()),
})


class TestDatabricksOutputTypes:

    def test_pandas_dtypes_are_nullable_and_correct(self):
        df = DatabricksOutput(_TABLE).to_pandas()
        assert list(df.columns) == ["Name", "Quantity", "Price", "Active"]
        assert str(df["Name"].dtype) == "string[pyarrow]"
        assert str(df["Quantity"].dtype) == "int32[pyarrow]"
        assert str(df["Price"].dtype) == "double[pyarrow]"
        assert str(df["Active"].dtype) == "bool[pyarrow]"

    def test_integer_value_is_not_coerced_to_float(self):
        df = DatabricksOutput(_TABLE).to_pandas()
        assert df["Quantity"].iloc[0] == 10
        assert isinstance(df["Quantity"].iloc[0], (int, np.integer))
        assert df["Quantity"].iloc[1] is pd.NA

    def test_numpy_cell_types_match_model_types(self):
        row = DatabricksOutput(_TABLE).to_numpy()[0]
        name, quantity, price, active = row
        assert isinstance(name, str) and name == "Widget"
        assert isinstance(quantity, (int, np.integer)) and quantity == 10
        assert isinstance(price, (float, np.floating)) and price == 4.5
        assert isinstance(active, (bool, np.bool_)) and active is True

    def test_numpy_missing_value_is_pd_na(self):
        row = DatabricksOutput(_TABLE).to_numpy()[1]
        assert row[1] is pd.NA
