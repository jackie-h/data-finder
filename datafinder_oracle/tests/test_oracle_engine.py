"""Tests of oracle_engine.py that need no database: how an ``oracle://`` URL is read, which the engine and the catalog reader both make their connection
from, and that an engine made from one connects to nothing until a query runs. What a query gives is specced for each engine, and runs in the container
(``pytest -m oracle``)."""
import oracledb
import pytest

from datafinder import MappingRuntime
from datafinder.session import runner_from
from datafinder_oracle.oracle_engine import OracleEngine, connect_for
from datafinder_oracle.oracle_reader import OracleCatalogReader


@pytest.fixture
def connects(monkeypatch):
    """What ``oracledb.connect`` is called with."""
    calls: list[dict] = []

    def connect(**arguments):
        calls.append(arguments)
        return object()
    monkeypatch.setattr(oracledb, "connect", connect)
    return calls


def test_the_user_password_host_port_and_service_are_read_from_the_url(connects):
    connect_for("oracle://scott:tiger@db.example.com:1522/ORCLPDB1")()
    assert connects == [{"user": "scott", "password": "tiger", "dsn": "db.example.com:1522/ORCLPDB1"}]


def test_the_port_is_1521_when_the_url_has_none(connects):
    connect_for("oracle://scott:tiger@db.example.com/ORCLPDB1")()
    assert connects[0]["dsn"] == "db.example.com:1521/ORCLPDB1"


def test_a_user_and_password_are_percent_decoded(connects):
    connect_for("oracle://sc%40tt:p%3Ass%2Fw%40rd@host/svc")()
    assert (connects[0]["user"], connects[0]["password"]) == ("sc@tt", "p:ss/w@rd")


def test_the_url_is_read_when_the_function_is_made_and_a_connection_is_made_each_time_it_is_called(connects):
    connect = connect_for("oracle://scott:tiger@host/svc")
    assert connects == []
    connect()
    connect()
    assert len(connects) == 2


def test_an_oracle_url_makes_an_engine_that_has_connected_to_nothing(connects):
    engine = runner_from("oracle://scott:tiger@host/svc")
    assert isinstance(engine, OracleEngine) and engine.pool.size == 0 and connects == []
    MappingRuntime("qa", "Finance Mapping", engine).close()


def test_the_catalog_reader_reads_a_url_as_the_engine_does(connects):
    reader = OracleCatalogReader.from_url("oracle://scott:tiger@host:1599/svc")
    assert reader.name == "svc"
    reader._connect()
    assert connects == [{"user": "scott", "password": "tiger", "dsn": "host:1599/svc"}]
