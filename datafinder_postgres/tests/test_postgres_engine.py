"""Tests of postgres_engine.py that need no database: a URL makes an engine that connects to nothing, and the engine's queries use its pool, which keeps a
connection between them and does not leave a transaction open on it. What a query gives is specced for each engine, and runs in the container (``pytest -m postgres``)."""
from datafinder import MappingRuntime, StringAttribute
from datafinder.session import runner_from
from datafinder_postgres.postgres_engine import PostgresEngine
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
        engine.select(None, None, _COLUMNS, _OWNER, NoOperation(), timeout_ms=5000)  # pyright: ignore[reportArgumentType]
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
