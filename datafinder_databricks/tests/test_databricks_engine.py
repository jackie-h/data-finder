"""Tests of databricks_engine.py."""
import datetime

import numpy as np
import pandas as pd
import pytest

import pyarrow as pa
from datafinder import MappingRuntime, Session, StringAttribute, build_query_specification
from datafinder_databricks.databricks_engine import DatabricksEngine, DatabricksOutput
from model.relational import Column, NoOperation, Table, Table as _OwnerTable
from unittest.mock import MagicMock, patch


# --- from test_databricks_engine.py

_OWNER_ACCOUNTS = _OwnerTable('accounts', [])

_DATE = datetime.date(2024, 1, 1)


def _make_table_and_attr():
    col = Column("NAME", "VARCHAR")
    table = Table("accounts", [col])
    attr = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_ACCOUNTS)
    return table, attr


class TestDatabricksEngine:
    """The engine is made of the credentials, or of a URL by a ``MappingRuntime``, and connects to Databricks only when a query runs."""

    @patch("databricks.sql.connect")
    def test_select_connects_with_its_credentials_and_returns_output(self, mock_connect):
        arrow_table = pa.table({"Name": ["Acme"]})
        mock_cursor = MagicMock()
        mock_cursor.fetchall_arrow.return_value = arrow_table
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_connect.return_value.__enter__.return_value = mock_conn

        table, attr = _make_table_and_attr()
        output = DatabricksEngine("host", "path", "token").select(build_query_specification(_DATE, _DATE, [attr], table, NoOperation()))
        df = output.to_pandas()
        assert list(df["Name"]) == ["Acme"]
        mock_connect.assert_called_once_with(server_hostname="host", http_path="path", access_token="token")

    @patch("databricks.sql.connect")
    def test_a_url_gives_the_credentials_and_nothing_connects_before_a_query_runs(self, mock_connect):
        engine = DatabricksEngine.from_url("databricks://:dapi%2Fsecret@adb-1.azuredatabricks.net/sql/1.0/warehouses/abc")
        assert (engine._server_hostname, engine._http_path, engine._access_token) == ("adb-1.azuredatabricks.net", "/sql/1.0/warehouses/abc", "dapi/secret")
        mock_connect.assert_not_called()

    @pytest.mark.parametrize("url", ["databricks://host/sql/1.0/warehouses/abc", "databricks://:token@host", "databricks://:token@host/"])
    def test_a_url_that_lacks_the_token_or_the_path_is_refused(self, url):
        with pytest.raises(ValueError, match="^A Databricks connection is databricks://:<access token>@<server hostname>/<http path>$"):
            DatabricksEngine.from_url(url)

    def test_a_session_makes_the_engine_of_a_databricks_url(self):
        with Session(MappingRuntime("prod", "Finance Mapping", "databricks://:token@host/sql/1.0/warehouses/abc")) as session:
            assert isinstance(session.only_runner(), DatabricksEngine)


class TestTimeoutCancelsTheQuery:
    """A query that times out is cancelled on Databricks, and not only no longer waited for."""

    def _select(self, cursor, timeout_ms=50):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        table, attr = _make_table_and_attr()
        with patch("databricks.sql.connect") as connect:
            connect.return_value.__enter__.return_value = conn
            return DatabricksEngine("host", "path", "token").select(build_query_specification(_DATE, _DATE, [attr], table, NoOperation()), timeout_ms=timeout_ms)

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
