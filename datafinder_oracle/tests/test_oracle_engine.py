"""Tests of oracle_engine.py that need no database: how an ``oracle://`` URL is read, which the engine and the catalog reader both make their connection
from, and that an engine made from one connects to nothing until a query runs. What a query gives is specced for each engine, and runs in the container
(``pytest -m oracle``)."""
import oracledb
import pytest

from datafinder import Authentication, BasicAuthentication, KerberosAuthentication, MappingRuntime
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


@pytest.fixture
def client(monkeypatch):
    """The thin mode of oracledb, and what ``init_oracle_client`` is called with: loading the client libraries makes it thick, as the real call does."""
    state = {"thin": True, "init": []}

    def init_oracle_client(**arguments):
        state["init"].append(arguments)
        state["thin"] = False
    monkeypatch.setattr(oracledb, "is_thin_mode", lambda: state["thin"])
    monkeypatch.setattr(oracledb, "init_oracle_client", init_oracle_client)
    return state["init"]


def test_basic_authentication_takes_the_place_of_the_user_and_password_of_the_url(connects):
    connect_for("oracle://scott:tiger@db:1521/SVC", BasicAuthentication("alice", "secret"))()
    assert connects == [{"user": "alice", "password": "secret", "dsn": "db:1521/SVC"}]


def test_basic_authentication_is_how_a_url_without_a_user_is_given_one(connects):
    connect_for("oracle://db/SVC", BasicAuthentication("alice", "secret"))()
    assert connects == [{"user": "alice", "password": "secret", "dsn": "db:1521/SVC"}]


def test_basic_authentication_does_not_show_the_password(connects):
    assert "secret" not in repr(BasicAuthentication("alice", "secret"))


def test_kerberos_loads_the_thick_client_with_the_config_dir_and_connects_with_external_authentication(connects, client):
    connect_for("oracle://db.example.com/SVC", "kerberos", config_dir="/etc/oracle")()
    assert client == [{"config_dir": "/etc/oracle"}]
    assert connects == [{"dsn": "db.example.com:1521/SVC", "externalauth": True, "config_dir": "/etc/oracle"}]


def test_kerberos_loads_the_thick_client_once_for_all_the_connections(connects, client):
    connect = connect_for("oracle://db/SVC", KerberosAuthentication())
    connect()
    connect()
    assert client == [{"config_dir": None}]
    assert len(connects) == 2


def test_kerberos_does_not_load_the_client_when_it_is_loaded_already(connects, client):
    oracledb.init_oracle_client()  # the application did it, with its own settings
    client.clear()
    connect_for("oracle://db/SVC", "kerberos")()
    assert client == []
    assert connects == [{"dsn": "db:1521/SVC", "externalauth": True}]


def test_kerberos_ignores_the_user_and_password_of_the_url(connects, client):
    connect_for("oracle://scott:tiger@db/SVC", "kerberos")()
    assert connects == [{"dsn": "db:1521/SVC", "externalauth": True}]


def test_a_config_dir_is_given_to_the_connection_with_basic_authentication_too(connects):
    connect_for("oracle://scott:tiger@db/SVC", config_dir="/etc/oracle")()
    assert connects == [{"user": "scott", "password": "tiger", "dsn": "db:1521/SVC", "config_dir": "/etc/oracle"}]


def test_an_authentication_that_is_not_known_is_refused():
    with pytest.raises(ValueError, match="'ldap' is not known"):
        connect_for("oracle://db/SVC", "ldap")


def test_an_authentication_that_oracle_does_not_use_is_refused():
    class Token(Authentication):
        pass
    with pytest.raises(TypeError, match="Oracle does not use"):
        connect_for("oracle://db/SVC", Token())


def test_a_runtime_gives_its_authentication_and_config_dir_to_the_engine_of_a_url(connects, client):
    runtime = MappingRuntime("prod", "Finance Mapping", "oracle://db/SVC", authentication="kerberos", config_dir="/etc/oracle")
    engine = runtime.runner_for(None)
    assert isinstance(engine, OracleEngine)
    with engine.pool.connection():
        pass
    assert client == [{"config_dir": "/etc/oracle"}]
    assert connects == [{"dsn": "db:1521/SVC", "externalauth": True, "config_dir": "/etc/oracle"}]


def test_a_function_that_gives_a_connection_is_not_given_an_authentication():
    with pytest.raises(ValueError, match="for a URL"):
        OracleEngine(lambda: object(), authentication="kerberos")


def test_the_catalog_reader_of_a_url_connects_with_kerberos_too(connects, client):
    OracleCatalogReader.from_url("oracle://db/SVC", authentication="kerberos", config_dir="/etc/oracle")._connect()
    assert connects == [{"dsn": "db:1521/SVC", "externalauth": True, "config_dir": "/etc/oracle"}]
