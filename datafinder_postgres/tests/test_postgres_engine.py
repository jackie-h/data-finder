"""Tests of postgres_engine.py that need no database: a URL makes an engine that connects to nothing, and the engine's queries use its pool, which keeps a
connection between them and does not leave a transaction open on it. What a query gives is specced for each engine, and runs in the container (``pytest -m postgres``)."""
import sys
import types

import psycopg
import pytest

from datafinder import (
    Authentication, AwsIamAuthentication, BasicAuthentication, KerberosAuthentication, MappingRuntime, StringAttribute, build_query_specification,
)
from datafinder.session import runner_from
from datafinder_postgres.postgres_engine import PostgresEngine, connect_for
from datafinder_postgres.postgres_reader import PostgresCatalogReader
from model.relational import NoOperation, Table

_OWNER = Table("t", [])
_COLUMNS = [StringAttribute("Name", "name", "VARCHAR", _OWNER)]


class Cursor:
    description = [("name",)]

    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self

    def __exit__(self, *exception):
        return False

    def execute(self, statement):
        self.connection.statements.append(statement if isinstance(statement, str) else statement.decode())

    def fetchall(self):
        return [("a",)]


class Connection:
    def __init__(self):
        self.statements: list[str] = []
        self.commits = self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return Cursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def _engine():
    made: list[Connection] = []

    def connect():
        made.append(Connection())
        return made[-1]
    return PostgresEngine(connect), made


def test_a_postgresql_url_makes_an_engine_that_has_connected_to_nothing():
    for scheme in ("postgresql", "postgres"):
        engine = runner_from(f"{scheme}://user:pw@localhost:1/db")
        assert isinstance(engine, PostgresEngine) and engine.pool.size == 0
    runtime = MappingRuntime("qa", "Finance Mapping", "postgresql://user:pw@localhost:1/db")
    assert runtime.only_runner().pool.size == 0
    runtime.close()


def test_two_queries_use_one_connection_that_is_kept_between_them_and_holds_no_transaction():
    engine, made = _engine()
    for _ in range(2):
        engine.select(build_query_specification(None, None, _COLUMNS, _OWNER, NoOperation()), timeout_ms=5000)
    assert len(made) == 1 and not made[0].closed
    assert made[0].rollbacks == 2  # returned to the pool each time, with no transaction left open
    assert made[0].statements[0] == "SET statement_timeout = 5000"
    engine.close()
    assert made[0].closed


def test_ddl_is_committed_on_the_connection_the_pool_gave():
    engine, made = _engine()
    engine.execute_ddl(["CREATE SCHEMA s", "CREATE VIEW s.v AS SELECT 1"])
    assert made[0].statements == ["CREATE SCHEMA s", "CREATE VIEW s.v AS SELECT 1"] and made[0].commits == 1
    engine.close()


def test_a_closed_engine_connects_to_nothing_more():
    engine, made = _engine()
    engine.close()
    try:
        engine.execute_ddl(["SELECT 1"])
    except RuntimeError:
        pass
    assert made == []


@pytest.fixture
def connects(monkeypatch):
    """What ``psycopg.connect`` is called with: the URL and the options."""
    calls: list[tuple] = []

    def connect(url, **options):
        calls.append((url, options))
        return object()
    monkeypatch.setattr(psycopg, "connect", connect)
    return calls


def test_a_url_is_connected_to_as_it_is_with_no_authentication(connects):
    connect_for("postgresql://scott:tiger@db/SVC")()
    assert connects == [("postgresql://scott:tiger@db/SVC", {})]


def test_basic_authentication_takes_the_place_of_the_user_and_password_of_the_url(connects):
    connect_for("postgresql://scott:tiger@db/SVC", BasicAuthentication("alice", "secret"))()
    assert connects == [("postgresql://scott:tiger@db/SVC", {"user": "alice", "password": "secret"})]


def test_basic_as_a_name_is_the_user_and_password_of_the_url(connects):
    connect_for("postgresql://scott:tiger@db/SVC", "basic")()
    assert connects == [("postgresql://scott:tiger@db/SVC", {})]


@pytest.mark.parametrize("kerberos", ["kerberos", "Kerberos", KerberosAuthentication()])
def test_kerberos_connects_with_gssapi_and_refuses_any_other_way_of_authenticating(connects, kerberos):
    connect_for("postgresql://alice@db.example.com/SVC", kerberos)()
    assert connects == [("postgresql://alice@db.example.com/SVC", {"require_auth": "gss"})]


def test_an_authentication_that_is_not_known_is_refused():
    with pytest.raises(ValueError, match="'ldap' is not known"):
        connect_for("postgresql://db/SVC", "ldap")


def test_an_authentication_that_postgresql_does_not_use_is_refused():
    class Token(Authentication):
        pass
    with pytest.raises(TypeError, match="PostgreSQL does not use"):
        connect_for("postgresql://db/SVC", Token())


def test_a_runtime_gives_its_authentication_to_the_engine_of_a_url(connects):
    runtime = MappingRuntime("prod", "Finance Mapping", "postgresql://alice@db/SVC", authentication="kerberos")
    engine = runtime.runner_for(None)
    assert isinstance(engine, PostgresEngine)
    with engine.pool.connection():
        pass
    assert connects == [("postgresql://alice@db/SVC", {"require_auth": "gss"})]


def test_a_function_that_gives_a_connection_is_not_given_an_authentication():
    with pytest.raises(ValueError, match="for a URL"):
        PostgresEngine(lambda: object(), authentication="kerberos")


def test_the_catalog_reader_of_an_engine_connects_with_its_authentication(monkeypatch):
    seen = []

    class Reading(Connection):
        def __enter__(self):
            return self

        def __exit__(self, *exception):
            return False
    monkeypatch.setattr(psycopg, "connect", lambda url, **options: seen.append((url, options)) or Reading())
    engine = PostgresEngine("postgresql://alice@db/SVC", authentication="kerberos")
    reader = engine.catalog_reader()
    assert isinstance(reader, PostgresCatalogReader)
    reader._query("SELECT 1")
    assert seen == [("postgresql://alice@db/SVC", {"require_auth": "gss"})]


@pytest.fixture
def tokens(monkeypatch):
    """A boto3 whose RDS client gives a token for each call: the clients it made, and what each token was asked for."""
    made = types.SimpleNamespace(clients=[], asked=[])

    class Rds:
        def generate_db_auth_token(self, **arguments):
            made.asked.append(arguments)
            return f"token-{len(made.asked)}"

    def client(service, region_name=None):
        made.clients.append((service, region_name))
        return Rds()
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=client))
    return made


def test_aws_iam_connects_with_a_token_of_the_user_and_host_of_the_url_as_the_password_over_tls(connects, tokens):
    url = "postgresql://app_user@mydb.cluster-x.eu-west-1.rds.amazonaws.com:5433/SVC"
    connect_for(url, AwsIamAuthentication("eu-west-1"))()
    assert tokens.clients == [("rds", "eu-west-1")]
    assert tokens.asked == [{"DBHostname": "mydb.cluster-x.eu-west-1.rds.amazonaws.com", "Port": 5433, "DBUsername": "app_user", "Region": "eu-west-1"}]
    assert connects == [(url, {"password": "token-1", "sslmode": "require"})]


def test_aws_iam_asks_for_a_new_token_for_each_connection_and_uses_the_port_5432_when_there_is_none(connects, tokens):
    connect = connect_for("postgresql://app_user@db/SVC", "aws_iam")
    connect()
    connect()
    assert [asked["Port"] for asked in tokens.asked] == [5432, 5432]
    assert [options["password"] for _, options in connects] == ["token-1", "token-2"]


def test_aws_iam_keeps_the_sslmode_of_the_url(connects, tokens):
    connect_for("postgresql://app_user@db/SVC?sslmode=verify-full", AwsIamAuthentication())()
    assert "sslmode" not in connects[0][1]


def test_aws_iam_needs_a_user_and_a_host_in_the_url():
    for url in ("postgresql://db/SVC", "postgresql:///SVC"):
        with pytest.raises(ValueError, match="needs the user and the host"):
            connect_for(url, "aws_iam")


def test_aws_iam_without_boto3_says_which_extra_to_install(connects, monkeypatch):
    monkeypatch.setitem(sys.modules, "boto3", None)  # an import of it fails
    with pytest.raises(ImportError, match=r"data-finder\[aws_iam\]"):
        connect_for("postgresql://app_user@db/SVC", "aws_iam")()
