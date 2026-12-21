"""Tests of clickhouse_engine.py that the specs do not show: how a URL says a server or chDB, that nothing connects before a query runs, what a query asks of a
server, and that a session or client that was given is not closed with the engine. (chDB keeps one data path for the whole process, so these tests use the
specs' session and never make another one; a real server is run by ``test_clickhouse_server_specs.py``.)"""
import pyarrow as pa
import pytest

from datafinder import MappingRuntime
from datafinder.session import runner_from
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine, _Embedded, _Server


def _one(session, sql):
    return session.query(sql, "CSV").bytes().decode().strip()


class FakeClient:
    """What ``clickhouse_connect`` gives: records the calls, and gives the rows or raises the error it was asked to."""

    def __init__(self, fail: Exception | None = None):
        self.calls: list = []
        self.fail = fail
        self.closed = False

    def query_arrow(self, query, settings=None, use_strings=None):
        self.calls.append(("query_arrow", query, settings, use_strings))
        if self.fail is not None:
            raise self.fail
        return pa.table({"x": [1]})

    def command(self, statement):
        self.calls.append(("command", statement))

    def close(self):
        self.closed = True


def test_a_url_with_no_host_is_chdb_and_makes_no_session_until_a_query_runs():
    for url, path in (("clickhouse://", None), ("clickhouse:///some/folder", "/some/folder"), ("clickhouse:///./relative", "./relative")):
        engine = runner_from(url)
        assert isinstance(engine, ClickHouseEngine) and isinstance(engine._link, _Embedded)
        assert engine._link._own is None and engine._link._path == path


def test_a_url_with_a_host_is_a_server_that_connects_to_nothing_until_a_query_runs(monkeypatch):
    import clickhouse_connect
    monkeypatch.setattr(clickhouse_connect, "get_client", lambda **kwargs: pytest.fail("connected"))
    engine = runner_from("clickhouse://scott:p%40ss@db.example.com:9000/sales")
    assert isinstance(engine, ClickHouseEngine) and isinstance(engine._link, _Server)
    assert engine._link._arguments == dict(host="db.example.com", port=9000, username="scott", password="p@ss", database="sales", secure=False, verify=True)


def test_a_server_url_has_defaults_and_options():
    arguments = runner_from("clickhouse://localhost?secure=true&verify=false")._link._arguments
    assert arguments == dict(host="localhost", port=None, username="default", password="", database="default", secure=True, verify=False)


def test_the_first_query_connects_once_with_the_settings_a_session_would_have_given(monkeypatch):
    import clickhouse_connect
    made: list = []

    def get_client(**kwargs):
        made.append(kwargs)
        return FakeClient()

    monkeypatch.setattr(clickhouse_connect, "get_client", get_client)
    engine = ClickHouseEngine(host="h", port=8123)
    assert made == []
    engine.query_arrow("SELECT 1")
    engine.query_arrow("SELECT 2")
    assert len(made) == 1 and made[0]["autogenerate_session_id"] is False  # queries run at the same time, which one session id would refuse
    assert made[0]["settings"] == {"session_timezone": "UTC", "join_use_nulls": 1}


def test_a_query_to_a_server_carries_its_settings_and_a_timeout_the_server_enforces():
    client = FakeClient()
    ClickHouseEngine(client=client).query_arrow("SELECT 1", timeout_ms=2500)
    assert client.calls == [("query_arrow", "SELECT 1", {"session_timezone": "UTC", "join_use_nulls": 1, "max_execution_time": 2.5}, True)]


@pytest.mark.parametrize("message", ["Code: 159. DB::Exception: Timeout exceeded: elapsed 1 seconds (TIMEOUT_EXCEEDED)", "Code: 159. DB::Exception: Timeout", "Read timed out"])
def test_a_query_that_the_server_stops_is_a_timeout_error(message):
    with pytest.raises(TimeoutError, match="^Query exceeded 1500ms timeout$"):
        ClickHouseEngine(client=FakeClient(RuntimeError(message))).query_arrow("SELECT 1", timeout_ms=1500)


def test_any_other_error_says_which_sql_it_was_for():
    with pytest.raises(RuntimeError, match="no such table") as caught:
        ClickHouseEngine(client=FakeClient(RuntimeError("no such table"))).query_arrow("SELECT * FROM nope")
    assert "SQL: SELECT * FROM nope" in caught.value.__notes__


def test_a_setting_in_the_ddl_is_not_sent_to_a_server_and_the_rest_is():
    client = FakeClient()
    ClickHouseEngine(client=client).execute_ddl(["SET session_timezone = 'UTC'", "CREATE DATABASE `a`", "  set x = 1", "DROP DATABASE `a`"])
    assert client.calls == [("command", "CREATE DATABASE `a`"), ("command", "DROP DATABASE `a`")]


def test_a_client_that_was_given_is_not_closed_with_the_engine_and_one_it_made_is(monkeypatch):
    import clickhouse_connect
    given = FakeClient()
    ClickHouseEngine(client=given).close()
    assert given.closed is False
    own = FakeClient()
    monkeypatch.setattr(clickhouse_connect, "get_client", lambda **kwargs: own)
    engine = ClickHouseEngine(host="h")
    engine.query_arrow("SELECT 1")
    engine.close()
    assert own.closed is True


def test_an_engine_has_the_session_or_the_client_of_its_kind_only():
    with pytest.raises(TypeError, match="has no chDB session"):
        ClickHouseEngine(client=FakeClient()).session
    with pytest.raises(TypeError, match="has no client"):
        ClickHouseEngine().client


def test_closing_an_engine_that_connected_to_nothing_does_nothing():
    runner_from("clickhouse://").close()
    runner_from("clickhouse://localhost").close()


def test_a_session_that_was_given_is_not_closed_with_the_engine(clickhouse):
    runtime = MappingRuntime("local", "Finance Mapping", ClickHouseEngine(clickhouse))
    assert runtime.only_runner().session is clickhouse
    assert _one(runtime.only_runner().session, "SELECT 1") == "1"
    runtime.close()
    assert _one(clickhouse, "SELECT 2") == "2"
