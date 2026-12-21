"""Tests of session.py: which runtime and connection a query runs on, and how long they live. The queries are the finders' (``FinderResult``), run on stand-in
runners that say which of them answered; what a runner does with the query is specced for each engine."""
import datetime
import types

import pytest

from datafinder import AmbiguousRuntimeError, FinderResult, MappingRuntime, NoRuntimeError, Session, current_session, only_runner
from datafinder import session as session_module
from datafinder.sql_query_builder import stores_read
from datafinder.typed_attributes import StringAttribute
from model.milestoning import MilestonedTable, ProcessingTemporalColumns
from model.mapping import Mapping
from model.relational import Column, Database, JoinKind, JoinOperation, JoinTreeNodeOperation, NoOperation, Schema, Table, stores_of


class Runner:
    """Stands in for the runner of a connection: ``sql`` says which one wrote it, and ``close`` is counted."""

    def __init__(self, name):
        self.name = name
        self.closed = 0

    def select(self, *args, **kwargs):
        raise NotImplementedError

    def sql(self, *args, **kwargs):
        return self.name

    def close(self):
        self.closed += 1


def _close_current_session():
    session = current_session()
    if session is not None:
        session.close()


@pytest.fixture(autouse=True)
def no_session_is_left_current():
    _close_current_session()  # none that an earlier test made is current
    yield
    _close_current_session()  # and none is left for the next


def _processing(qualified_name, store="finance_db"):
    """A table of that schema and name, in the data store."""
    schema, name = qualified_name.split(".")
    return MilestonedTable(name, [], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")), schema=Schema(schema, Database(store)))


def _trades(store="trading_db"):
    return _processing("trading.trades", store)


def _query(table=None, joined=None, mapping="Finance Mapping") -> FinderResult:
    """What ``find_all`` returns for a trade, with the symbol and, when ``joined`` is a table, the name of its account."""
    table = table or _trades()
    columns = [StringAttribute("Symbol", "sym", "VARCHAR", table)]
    if joined is not None:
        join = JoinOperation.on_keys("Account", joined, Column("account_id", "INT", table), Column("id", "INT", joined), JoinKind.LEFT)
        columns.append(StringAttribute("Account Name", "name", "VARCHAR", joined, JoinTreeNodeOperation(join)))
    return FinderResult(None, datetime.date(2024, 1, 1), columns, table, NoOperation(), mapping=Mapping(mapping, []))


def _runtime(name, url_or_runner, mapping="Finance Mapping"):
    return MappingRuntime(name, mapping, url_or_runner)


# --- which runtime a query runs on ---

def test_the_one_runtime_of_the_mapping_runs_the_query():
    Session(_runtime("qa", Runner("qa")))
    assert _query().runner_sql() == "qa"


def test_a_query_of_a_mapping_that_no_runtime_serves_is_refused():
    Session(_runtime("qa", Runner("qa"), mapping="Orgchart Mapping"))
    with pytest.raises(NoRuntimeError, match="No runtime in this session serves the mapping 'Finance Mapping'"):
        _query().runner_sql()


def test_two_runtimes_of_a_mapping_need_one_to_be_chosen():
    Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")))
    with pytest.raises(AmbiguousRuntimeError, match=r"has the runtimes qa, uat: choose one with `with session.on\(name\):`"):
        _query().runner_sql()


def test_a_runtime_chosen_with_on_runs_the_query_inside_the_block_only():
    session = Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")))
    with session.on("uat"):
        assert _query().runner_sql() == "uat"
    with pytest.raises(AmbiguousRuntimeError):
        _query().runner_sql()


def test_an_inner_on_replaces_the_outer_choice_for_the_same_mapping_and_the_outer_returns_after_it():
    session = Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")))
    with session.on("qa"):
        with session.on("uat"):
            assert _query().runner_sql() == "uat"
        assert _query().runner_sql() == "qa"


def test_a_choice_for_one_mapping_leaves_the_other_mappings_alone():
    session = Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")), _runtime("hr", Runner("hr"), mapping="Orgchart Mapping"))
    with session.on("uat"):
        assert _query().runner_sql() == "uat"
        assert _query(mapping="Orgchart Mapping").runner_sql() == "hr"


def test_a_runtime_that_is_not_in_the_session_cannot_be_chosen():
    session = Session(_runtime("qa", Runner("qa")))
    with pytest.raises(KeyError, match="No runtime of the name prod"):
        with session.on("prod"):
            pass


def test_each_runs_the_query_on_every_runtime_of_the_mapping():
    session = Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")), _runtime("hr", Runner("hr"), mapping="Orgchart Mapping"))
    assert session.each(lambda: _query().runner_sql(), mapping="Finance Mapping") == {"qa": "qa", "uat": "uat"}


def test_a_query_with_no_session_is_refused_and_says_how_to_make_one():
    assert current_session() is None
    with pytest.raises(NoRuntimeError, match=r"There is no session to run the query on: make one, as Session\(MappingRuntime\(name, mapping, connection\)\)"):
        _query().runner_sql()
    with pytest.raises(NoRuntimeError, match="no session"):
        only_runner()


def test_a_query_that_is_not_from_a_mapping_runs_on_the_only_runtime():
    Session(_runtime("qa", Runner("qa")))
    assert _query(Table("by_hand", [])).runner_sql() == "qa"


def test_the_runner_of_the_session_is_the_one_connection_of_its_one_runtime_and_is_refused_when_there_are_two():
    qa = Runner("qa")
    session = Session(_runtime("qa", qa))
    assert only_runner() is qa
    session.close()
    Session(_runtime("qa", Runner("qa")), _runtime("uat", Runner("uat")))
    with pytest.raises(AmbiguousRuntimeError):
        only_runner()


# --- the connection of a data store ---

def test_a_query_runs_on_the_connection_of_its_data_store():
    Session(_runtime("prod", {"trading_db": Runner("trading"), "reference_db": Runner("reference")}))
    assert _query(_trades("trading_db")).runner_sql() == "trading"
    assert _query(_trades("reference_db")).runner_sql() == "reference"


def test_a_data_store_that_has_no_connection_is_refused_with_the_stores_it_has():
    Session(_runtime("prod", {"trading_db": Runner("trading")}))
    with pytest.raises(NoRuntimeError, match="no connection for the data store 'reference_db' \\(it has trading_db\\)"):
        _query(_trades("reference_db")).runner_sql()


def test_a_query_that_reads_two_data_stores_is_refused_whatever_runs_it():
    joined = _processing("ref_data.account_master", store="reference_db")
    query = _query(_trades("trading_db"), joined)
    assert stores_read(query._query) == ["trading_db", "reference_db"]
    with pytest.raises(NotImplementedError, match=r"A query that reads tables of more than one data store \(trading_db, reference_db\) is not supported yet"):
        query.runner_sql()
    Session(_runtime("prod", {"trading_db": Runner("trading"), "reference_db": Runner("reference")}))
    with pytest.raises(NotImplementedError, match="more than one data store"):
        query.runner_sql()


def test_a_query_that_joins_tables_of_one_data_store_is_not_refused():
    joined = _processing("ref_data.account_master", store="trading_db")
    Session(_runtime("prod", {"trading_db": Runner("trading")}))
    assert _query(_trades("trading_db"), joined).runner_sql() == "trading"


def test_the_store_of_a_table_is_that_of_its_schema():
    assert stores_of(_trades("trading_db")) == ["trading_db"]
    assert stores_of(Table("by_hand", [])) == []


def _mapping_with_tables_in(*stores):
    """A stand-in for a Mapping whose tables are in these data stores."""
    property_mappings = [types.SimpleNamespace(target=types.SimpleNamespace(table=Table(f"t{i}", [], Schema("s", Database(store))))) for i, store in enumerate(stores)]
    return types.SimpleNamespace(name="Finance Mapping", mappings=[types.SimpleNamespace(property_mappings=property_mappings)])


def test_the_connections_of_a_runtime_are_those_of_the_data_stores_of_its_mapping():
    mapping = _mapping_with_tables_in("trading_db", "reference_db")
    MappingRuntime("ok", mapping, {"trading_db": Runner("a"), "reference_db": Runner("b")})
    with pytest.raises(ValueError, match="has connections for \\['trading_db'\\], but the mapping 'Finance Mapping' has the data stores \\['trading_db', 'reference_db'\\]"):
        MappingRuntime("short", mapping, {"trading_db": Runner("a")})
    with pytest.raises(ValueError, match="has connections for \\['other', 'trading_db'\\]"):
        MappingRuntime("extra", _mapping_with_tables_in("trading_db"), {"trading_db": Runner("a"), "other": Runner("b")})
    with pytest.raises(ValueError, match="has the data stores trading_db, reference_db: the runtime 'alone' needs a connection for each"):
        MappingRuntime("alone", mapping, Runner("a"))
    MappingRuntime("one", _mapping_with_tables_in("trading_db"), Runner("a"))


def test_the_data_stores_of_a_loaded_mapping_are_those_its_runtime_needs_connections_for():
    from datafinder_examples import example_path
    from mapping_markdown.markdown_mapping import load
    mapping = load(str(example_path("finance_mapping.md")))
    MappingRuntime("alone", mapping, Runner("a"))
    MappingRuntime("named", mapping, {"finance_db": Runner("a")})
    with pytest.raises(ValueError, match=r"has connections for \['reference_db'\], but the mapping 'Finance Mapping' has the data stores \['finance_db'\]"):
        MappingRuntime("wrong", mapping, {"reference_db": Runner("a")})


# --- how long they live ---

class Engine(Runner):
    """What a URL makes: counts how many were made, so that a connection is seen to be made when a query first runs and not before."""
    made: list = []

    def __init__(self, url):
        super().__init__(url)
        Engine.made.append(self)

    @classmethod
    def from_url(cls, url):
        return cls(url)


@pytest.fixture
def fake_scheme(monkeypatch):
    Engine.made = []
    monkeypatch.setitem(session_module._REGISTERED, "fake", Engine.from_url)
    return Engine


def test_a_runtime_makes_its_runner_when_a_query_first_runs_and_keeps_it(fake_scheme):
    Session(_runtime("qa", "fake://qa"))
    assert fake_scheme.made == []
    assert _query().runner_sql() == "fake://qa"
    assert _query().runner_sql() == "fake://qa"
    assert len(fake_scheme.made) == 1


def test_a_connection_that_is_a_url_of_an_unknown_scheme_is_refused():
    with pytest.raises(ValueError, match="No backend is known for the connection 'nosuch://x'"):
        _runtime("qa", "nosuch://x").runner_for(None)


def test_a_new_session_closes_the_one_it_replaces(fake_scheme):
    first = Session(_runtime("qa", "fake://one"))
    _query().runner_sql()
    second = Session(_runtime("qa", "fake://two"))
    assert first.closed and not second.closed
    assert current_session() is second
    assert fake_scheme.made[0].closed == 1
    with pytest.raises(NoRuntimeError, match="closed"):
        first.runtime_for("Finance Mapping")


def test_a_session_that_is_not_made_current_leaves_the_current_one_alone():
    first = Session(_runtime("qa", Runner("qa")))
    other = Session(_runtime("uat", Runner("uat")), make_current=False)
    assert current_session() is first and not first.closed
    other.close()
    assert current_session() is first


def test_a_session_in_a_with_block_closes_its_runners_at_the_end_and_is_no_longer_current():
    runner = Runner("qa")
    with Session(_runtime("qa", runner)) as session:
        assert current_session() is session
        _query().runner_sql()
    assert current_session() is None
    assert session.closed and runner.closed == 1
    with pytest.raises(NoRuntimeError):
        session.only_runner()


def test_closing_a_session_twice_closes_each_runner_once_and_a_runtime_that_was_closed_refuses_queries():
    runner = Runner("qa")
    session = Session(_runtime("qa", runner))
    _query().runner_sql()
    session.close()
    session.close()
    assert runner.closed == 1
    with pytest.raises(NoRuntimeError, match="The runtime 'qa' is closed"):
        session.runtimes["qa"].runner_for(None)


def test_two_runtimes_of_one_name_in_a_session_are_refused():
    with pytest.raises(ValueError, match="two runtimes of the same name: qa"):
        Session(_runtime("qa", Runner("a")), _runtime("qa", Runner("b")))


def test_the_backends_are_those_that_installed_packages_declare_and_the_core_names_none():
    import inspect
    assert {"duckdb", "postgresql", "postgres", "oracle", "clickhouse", "spark", "databricks", "graphql"} <= set(session_module.backends())
    source = inspect.getsource(session_module).lower()
    assert not any(name in source for name in ("datafinder_duckdb", "datafinder_postgres", "datafinder_oracle", "datafinder_spark", "datafinder_clickhouse"))


def test_a_scheme_that_no_package_declares_is_refused_with_the_schemes_there_are():
    with pytest.raises(ValueError, match=r"^No backend is known for the connection 'nope://x' \(schemes: .*duckdb"):
        Session(_runtime("qa", "nope://x")).only_runner()


def test_the_options_of_a_runtime_go_to_the_backend_that_makes_a_runner_of_a_url(monkeypatch):
    given = {}

    def make(url, **options):
        given.update(url=url, **options)
        return object()
    monkeypatch.setitem(session_module._REGISTERED, "fake", make)
    session_module.runner_from("fake:///x", authentication="kerberos", config_dir="/etc")
    assert given == {"url": "fake:///x", "authentication": "kerberos", "config_dir": "/etc"}


def test_a_backend_that_takes_no_options_refuses_them(fake_scheme):
    with pytest.raises(TypeError):
        session_module.runner_from("fake:///x", authentication="kerberos")
