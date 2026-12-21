"""Tests of clickhouse_engine.py that the specs do not show: an engine made from a URL makes no session until a query runs, and one that was given a session
does not close it. (chDB keeps one data path for the whole process, so these tests use the specs' session and never make another one.)"""
from datafinder import MappingRuntime
from datafinder.session import runner_from
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine


def _one(session, sql):
    return session.query(sql, "CSV").bytes().decode().strip()


def test_a_url_makes_an_engine_that_has_made_no_session():
    for url, path in (("clickhouse://", None), ("clickhouse:///some/folder", "/some/folder"), ("clickhouse://relative", "relative")):
        engine = runner_from(url)
        assert isinstance(engine, ClickHouseEngine) and engine._own is None and engine._path == path


def test_closing_an_engine_that_made_no_session_does_nothing():
    runner_from("clickhouse://").close()


def test_a_session_that_was_given_is_not_closed_with_the_engine(clickhouse):
    runtime = MappingRuntime("local", "Finance Mapping", ClickHouseEngine(clickhouse))
    assert runtime.only_runner().session is clickhouse
    assert _one(runtime.only_runner().session, "SELECT 1") == "1"
    runtime.close()
    assert _one(clickhouse, "SELECT 2") == "2"
