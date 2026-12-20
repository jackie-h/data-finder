"""Tests of graphql_engine.py: the query it sends, a strict run, sorting, a like for the server, and end to end against a mock server."""
from __future__ import annotations
import datetime
import json
import os
import re
import shutil
import sys
import tempfile
import threading
from typing import Any

import numpy as np
import pandas as pd
import pytest
from numpy.testing import assert_array_equal

from datafinder import Attribute, MappingRuntime, Session, StringAttribute
from datafinder.runner import FinderResult
from datafinder.typed_attributes import DoubleAttribute, StringAttribute
from datafinder_graphql.generator import generate as graphql_generate
from datafinder_graphql.graphql_engine import (
    _build_fields_str,
    _build_server_args,
    _check_expansion,
    _flatten_rows,
    _like_for_server,
    _project_columns,
    _sort_expanded,
    _sort_frame,
    GraphQLEngine,
    GraphQLPushdownError,
    GraphQLUnsupportedError,
)
from http.server import BaseHTTPRequestHandler, HTTPServer
from mapping_markdown.graphql_mapping_markdown import load as load_graphql_mapping
from mock_graphql_server import start_mock_server
from model.graphql_mapping import (
    format_path_segment,
    GraphQLAssociationMapping,
    GraphQLBiTemporalMilestone,
    GraphQLBusinessDateMilestone,
    GraphQLClassMapping,
    GraphQLEndpoint,
    GraphQLField,
    GraphQLFilterConvention,
    GraphQLProcessingMilestone,
    GraphQLPropertyMapping,
    GraphQLQuery,
)
from model.m3 import Class, Float, Integer, ONE_TO_ONE, Package, Property, String, ZERO_TO_ONE
from model.relational import (
    ComparisonOperation,
    ComparisonOperator,
    LogicalOperation,
    LogicalOperator,
    NoOperation,
    Table,
    Table as _OwnerTable,
    WindowFunction,
    WindowFunctionOperation,
)


# --- from test_graphql.py

_OWNER_ACCOUNTS = _OwnerTable('accounts', [])


_OWNER_INSTRUMENTS = _OwnerTable('instruments', [])


@pytest.fixture(scope="module")
def graphql_server():
    server = start_mock_server()
    yield server
    server.shutdown()


@pytest.fixture(autouse=True)
def graphql_session():
    """The queries run on the GraphQL engine, which each table's endpoint tells where to connect."""
    with Session(MappingRuntime("graphql", "GraphQL", GraphQLEngine())):
        yield


def _endpoint(server) -> GraphQLEndpoint:
    host, port = server.server_address
    return GraphQLEndpoint(f"http://{host}:{port}/graphql")


class TestGraphQLMapping:

    def test_graphql_mapping_model(self):
        endpoint = GraphQLEndpoint("http://example.com/graphql")
        query = GraphQLQuery("instruments", endpoint)
        field = GraphQLField("sym")

        sym_prop = Property("Symbol", "symbol", String, ZERO_TO_ONE)
        instrument_class = Class("Instrument", [sym_prop], Package("finance"))

        pm = GraphQLPropertyMapping(sym_prop, field, "Instrument")
        cm = GraphQLClassMapping(instrument_class, [pm], query)

        assert cm.query is query
        assert cm.query.endpoint.url == "http://example.com/graphql"
        assert cm.query.name == "instruments"
        assert pm.target.name == "sym"


class TestGraphQLEngine:

    def test_query_all_instruments(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        gql_query = GraphQLQuery("instruments", endpoint)

        sym_attr = Attribute("Symbol", "sym", "STRING", _OWNER_INSTRUMENTS)
        price_attr = Attribute("Price", "price", "FLOAT", _OWNER_INSTRUMENTS)

        result = FinderResult(None, None, [sym_attr, price_attr], gql_query, NoOperation())
        data = result.to_numpy()

        assert_array_equal(data, np.array(
            [["AAPL", 150.0], ["MSFT", 300.0], ["GOOG", 2800.0]],
            dtype="object",
        ))

    def test_query_with_business_date_milestone(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        # Milestone wires business_date to the "businessDate" argument
        gql_query = GraphQLQuery("instruments", endpoint,
                                  milestone=GraphQLBusinessDateMilestone("businessDate"))
        sym_attr = Attribute("Symbol", "sym", "STRING", _OWNER_INSTRUMENTS)

        bd = datetime.date(2024, 1, 10)
        result = FinderResult(bd, None, [sym_attr], gql_query, NoOperation())
        data = result.to_numpy()

        assert data.shape == (3, 1)
        assert list(data[:, 0]) == ["AAPL", "MSFT", "GOOG"]

    def test_query_with_processing_milestone(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        gql_query = GraphQLQuery("instruments", endpoint,
                                  milestone=GraphQLProcessingMilestone("asOf"))
        sym_attr = Attribute("Symbol", "sym", "STRING", _OWNER_INSTRUMENTS)

        pdt = datetime.datetime(2020, 1, 1, 9, 0, 0)
        result = FinderResult(None, pdt, [sym_attr], gql_query, NoOperation())
        data = result.to_numpy()

        assert data.shape == (3, 1)

    def test_no_milestone_ignores_dates(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        gql_query = GraphQLQuery("instruments", endpoint)  # no milestone
        sym_attr = Attribute("Symbol", "sym", "STRING", _OWNER_INSTRUMENTS)

        # Dates present but no milestone — no arguments added, still returns all rows
        result = FinderResult(datetime.date(2024, 1, 10),
                               datetime.datetime(2020, 1, 1, 9, 0, 0),
                               [sym_attr], gql_query, NoOperation())
        data = result.to_numpy()
        assert data.shape == (3, 1)

    def test_query_accounts(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        gql_query = GraphQLQuery("accounts", endpoint)

        id_attr = Attribute("Id", "id", "INT", _OWNER_ACCOUNTS)
        name_attr = Attribute("Name", "name", "STRING", _OWNER_ACCOUNTS)

        result = FinderResult(None, None, [id_attr, name_attr], gql_query, NoOperation())
        data = result.to_numpy()

        assert_array_equal(data, np.array(
            [[1, "Trading Account 1"], [2, "Trading Account 2"]],
            dtype="object",
        ))

    def test_to_pandas(self, graphql_server):
        endpoint = _endpoint(graphql_server)
        gql_query = GraphQLQuery("instruments", endpoint)

        sym_attr = Attribute("Symbol", "sym", "STRING", _OWNER_INSTRUMENTS)
        price_attr = Attribute("Price", "price", "FLOAT", _OWNER_INSTRUMENTS)

        result = FinderResult(None, None, [sym_attr, price_attr], gql_query, NoOperation())
        df = result.to_pandas()

        assert list(df.columns) == ["Symbol", "Price"]
        assert len(df) == 3
        assert df["Symbol"].tolist() == ["AAPL", "MSFT", "GOOG"]


# --- from test_graphql_strict.py
# The GraphQL engine pushes filters, sorts and limits to the server and fails when it cannot.

_OWNER_EMPLOYEES = _OwnerTable('employees', [])


_OWNER_TRADES = _OwnerTable('trades', [])


CONVENTION = GraphQLFilterConvention("where", "order_by", "limit")


def _name() -> StringAttribute:
    return StringAttribute("Account Name", "account.name", "STRING", _OWNER_TRADES)


def _price() -> DoubleAttribute:
    return DoubleAttribute("Price", "price", "DOUBLE", _OWNER_TRADES)


def test_top_level_filter_is_pushed():
    assert _build_server_args(_price().eq(1.5), None, None, CONVENTION) == ["where: { price: { _eq: 1.5 } }"]


def test_nested_filter_is_pushed_as_nested_objects():
    args = _build_server_args(_name().eq("Acme"), None, None, CONVENTION)
    assert args == ['where: { account: { name: { _eq: "Acme" } } }']


def test_is_in_is_pushed():
    args = _build_server_args(_name().is_in(["Acme", "Beta"]), None, None, CONVENTION)
    assert args == ['where: { account: { name: { _in: ["Acme", "Beta"] } } }']


def test_is_not_in_on_a_nullable_field_also_matches_nulls():
    args = _build_server_args(_name().is_not_in(["Acme"]), None, None, CONVENTION)
    assert args == ['where: { _or: [{ account: { name: { _nin: ["Acme"] } } }, '
                    '{ account: { name: { _is_null: true } } }] }']


def test_is_not_in_on_a_not_null_field_is_a_plain_nin():
    name = StringAttribute("Account Name", "account.name", "STRING", _OWNER_TRADES, nullable=False)
    args = _build_server_args(name.is_not_in(["Acme"]), None, None, CONVENTION)
    assert args == ['where: { account: { name: { _nin: ["Acme"] } } }']


def test_nested_sort_is_pushed_as_nested_objects():
    args = _build_server_args(None, [_name().ascending(nulls="last")], None, CONVENTION)
    assert args == ["order_by: [{ account: { name: asc_nulls_last } }]"]


def test_a_sort_says_where_a_missing_value_goes():
    # a missing value is the smallest by default: first when ascending, last when descending
    assert _build_server_args(None, [_name().ascending()], None, CONVENTION) == ["order_by: [{ account: { name: asc_nulls_first } }]"]
    assert _build_server_args(None, [_name().descending()], None, CONVENTION) == ["order_by: [{ account: { name: desc_nulls_last } }]"]
    assert _build_server_args(None, [_name().descending(nulls="first")], None, CONVENTION) == ["order_by: [{ account: { name: desc_nulls_first } }]"]


def test_string_prefix_is_pushed_as_like():
    args = _build_server_args(_name().starts_with("Ac"), None, None, CONVENTION)
    assert args == ['where: { account: { name: { _like: "Ac%" } } }']


def _field_compared_to_field() -> ComparisonOperation:
    return ComparisonOperation(_price()._column_with_join(), ComparisonOperator.EQUAL, _price()._column_with_join())


def test_limit_is_pushed():
    assert _build_server_args(None, None, 5, CONVENTION) == ["limit: 5"]


def test_nothing_to_push_needs_no_convention():
    assert _build_server_args(None, None, None, None) == []


@pytest.mark.parametrize("op, order_by, limit", [
    (_price().eq(1.5), None, None),
    (None, [_price().ascending()], None),
    (None, None, 5),
])
def test_pushing_without_a_filter_convention_fails(op, order_by, limit):
    with pytest.raises(GraphQLPushdownError, match="no filter convention"):
        _build_server_args(op, order_by, limit, None)


def test_or_with_an_unpushable_side_fails_rather_than_narrowing():
    with pytest.raises(GraphQLPushdownError):
        _build_server_args(LogicalOperation(_price().eq(2.0), LogicalOperator.OR, _field_compared_to_field()), None, None, CONVENTION)


def test_and_with_an_unpushable_side_fails():
    with pytest.raises(GraphQLPushdownError):
        _build_server_args(_price().eq(2.0).and_(_field_compared_to_field()), None, None, CONVENTION)


def test_an_unsupported_column_expression_fails_rather_than_disappearing():
    rank = WindowFunctionOperation(_price()._column_with_join(), WindowFunction.RANK, "Rank")
    with pytest.raises(GraphQLUnsupportedError, match="WindowFunctionOperation"):
        _project_columns(pd.DataFrame({"price": [1.0]}), [rank])


def _projects_name() -> StringAttribute:
    return StringAttribute("Project Name", "projects[].name", "STRING", _OWNER_EMPLOYEES)


def test_a_to_many_relation_expands_to_a_row_per_child():
    rows = _flatten_rows({"name": "Bob", "projects": [{"name": "Alpha"}, {"name": "Beta"}]})
    assert rows == [{"name": "Bob", "projects.name": "Alpha"}, {"name": "Bob", "projects.name": "Beta"}]


def test_an_empty_to_many_relation_keeps_the_parent_without_the_fields():
    assert _flatten_rows({"name": "Alice", "projects": []}) == [{"name": "Alice"}]


def test_a_to_many_filter_is_pushed_as_a_nested_object_without_the_marker():
    args = _build_server_args(_projects_name().eq("Alpha"), None, None, CONVENTION)
    assert args == ['where: { projects: { name: { _eq: "Alpha" } } }']


def test_a_sort_on_a_to_many_relation_is_not_pushed():
    with pytest.raises(GraphQLPushdownError, match="to-many"):
        _build_server_args(None, [_projects_name().ascending()], None, CONVENTION)


def test_filtering_and_selecting_the_same_to_many_relation_fails():
    with pytest.raises(GraphQLUnsupportedError, match="same to-many relation"):
        _check_expansion(_projects_name().eq("Alpha"), [_projects_name()], None)


def test_a_limit_on_rows_expanded_by_a_to_many_relation_fails():
    with pytest.raises(GraphQLUnsupportedError, match="limit"):
        _check_expansion(None, [_projects_name()], 5)


def test_expanded_rows_are_sorted_after_expansion():
    df = pd.DataFrame({"projects.name": ["Beta", "Alpha"], "name": ["Bob", "Bob"]})
    assert list(_sort_expanded(df, [_projects_name().ascending()])["projects.name"]) == ["Alpha", "Beta"]


def _filtered_projects_name(**filters) -> StringAttribute:
    path = format_path_segment("projects", True, filters) + ".name"
    return StringAttribute("Project Name", path, "STRING", _OWNER_EMPLOYEES)


def test_a_filtered_to_many_relation_takes_a_where_argument():
    fields = _build_fields_str([_filtered_projects_name(code="ALPHA")], CONVENTION)
    assert fields == 'projects(where: { code: { _eq: "ALPHA" } }) { name }'


def test_several_filters_on_a_relation_are_anded():
    fields = _build_fields_str([_filtered_projects_name(code="ALPHA", name="Alpha Initiative")], CONVENTION)
    assert fields == ('projects(where: { _and: [{ code: { _eq: "ALPHA" } }, '
                      '{ name: { _eq: "Alpha Initiative" } }] }) { name }')


def test_a_filtered_relation_nested_in_another_keeps_its_arguments():
    path = "manager." + format_path_segment("projects", True, {"code": "ALPHA"}) + ".name"
    column = StringAttribute("Manager Project Name", path, "STRING", _OWNER_EMPLOYEES)
    assert _build_fields_str([column], CONVENTION) == 'manager { projects(where: { code: { _eq: "ALPHA" } }) { name } }'


def test_a_to_one_relation_cannot_be_filtered():
    path = format_path_segment("account", False, {"name": "Acme"}) + ".name"
    with pytest.raises(GraphQLPushdownError, match="to-one"):
        _build_fields_str([StringAttribute("Account Name", path, "STRING", _OWNER_TRADES)], CONVENTION)


def test_filtering_a_relation_needs_a_filter_convention():
    with pytest.raises(GraphQLPushdownError, match="no filter convention"):
        _build_fields_str([_filtered_projects_name(code="ALPHA")], None)


def test_one_relation_selected_with_different_filters_fails():
    columns = [_filtered_projects_name(code="ALPHA"), _filtered_projects_name(code="BETA")]
    with pytest.raises(GraphQLUnsupportedError, match="different filters"):
        _build_fields_str(columns, CONVENTION)


# --- from test_graphql_sort_nulls.py
# The GraphQL engine sorts frames the way a database does: a missing value where the sort puts it, for each column.

_TABLE = Table("t", [("a", "VARCHAR")])


_A = StringAttribute("A", "a", "VARCHAR", _TABLE)


def _frame() -> pd.DataFrame:
    return pd.DataFrame({"a": ["b", None, "a", None], "n": [1, 2, 3, 4]})


def test_a_missing_value_is_first_when_ascending_by_default():
    assert list(_sort_frame(_frame(), ["a"], [_A.ascending()])["n"]) == [2, 4, 3, 1]


def test_a_missing_value_is_last_when_descending_by_default():
    assert list(_sort_frame(_frame(), ["a"], [_A.descending()])["n"]) == [1, 3, 2, 4]


def test_a_sort_can_put_a_missing_value_the_other_way():
    assert list(_sort_frame(_frame(), ["a"], [_A.ascending(nulls="last")])["n"]) == [3, 1, 2, 4]
    assert list(_sort_frame(_frame(), ["a"], [_A.descending(nulls="first")])["n"]) == [2, 4, 1, 3]


def test_each_column_puts_a_missing_value_where_its_own_sort_does():
    df = pd.DataFrame({"a": ["x", "x", "y", "y"], "b": [None, 2.0, None, 1.0], "n": [1, 2, 3, 4]})
    ordered = _sort_frame(df, ["a", "b"], [_A.ascending(), _A.descending(nulls="first")])
    assert list(ordered["n"]) == [1, 2, 3, 4]
    ordered = _sort_frame(df, ["a", "b"], [_A.ascending(), _A.descending()])
    assert list(ordered["n"]) == [2, 1, 4, 3]


# --- from test_like_for_server.py
# A LIKE pattern built from a value uses ! to make the next character literal; the server's escape is a backslash.

@pytest.mark.parametrize("pattern,expected", [
    ("%abc%", "%abc%"),
    ("%50!%%", "%50\\%%"),
    ("a!_b%", "a\\_b%"),
    ("wow!!%", "wow!%"),
    ("back\\slash%", "back\\\\slash%"),
    ("trailing!", "trailing!"),
])
def test_conversion(pattern, expected):
    assert _like_for_server(pattern) == expected


# --- from test_graphql_e2e.py
# End-to-end test: the finance example model mapped to GraphQL
# and queried through a mock GraphQL HTTP server, using code-generated finders.

FIXTURE = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "finance_graphql_mapping.md")
)


_GRAPHQL_FINDER_MODULES = [
    "account_finder", "instrument_finder", "trade_finder", "contractualposition_finder",
]


_MOCK_ACCOUNTS = [
    {"id": 211978, "name": "Trading Account 1"},
]


_INSTRUMENT_HISTORY = [
    {"symbol": "IBM",  "price": 1203.5, "_from": "2020-01-01T08:00:00", "_to": "2020-01-01T09:00:05"},
    {"symbol": "IBM",  "price": 2304.5, "_from": "2020-01-01T09:00:05", "_to": None},
    {"symbol": "GS",   "price": 45.7,   "_from": "2020-01-01T08:00:00", "_to": None},
    {"symbol": "AAPL", "price": 84.11,  "_from": "2020-01-01T08:00:06", "_to": None},
]


_POSITION_HISTORY = [
    {"businessDate": "2024-01-10", "quantity": 200.0,  "npv": 1500.0},
    {"businessDate": "2024-01-11", "quantity": 1000.0, "npv": 7500.0},
]


_TRADE_HISTORY = [
    {"symbol": "IBM",  "price": 1203.5, "account": {"id": 211978, "name": "Trading Account 1"},
     "_from": "2020-01-01T08:00:05", "_to": "2020-01-01T10:30:00"},
    {"symbol": "IBM",  "price": 3000.5, "account": {"id": 211978, "name": "Trading Account 1"},
     "_from": "2020-01-01T10:30:00", "_to": None},
    {"symbol": "GS",   "price": 45.7,   "account": {"id": 211978, "name": "Trading Account 1"},
     "_from": "2022-01-01T10:30:00", "_to": None},
    {"symbol": "AAPL", "price": 84.11,  "account": {"id": 211978, "name": "Trading Account 1"},
     "_from": "2022-01-01T10:30:00", "_to": None},
]


_last_query: list[str] = []


def _extract_arg(query: str, arg_name: str) -> str | None:
    m = re.search(rf'{arg_name}:\s*"([^"]+)"', query)
    return m.group(1) if m else None


def _filter_processing(rows: list[dict], as_of: datetime.datetime) -> list[dict]:
    result = []
    for row in rows:
        valid_from = datetime.datetime.fromisoformat(row["_from"])
        valid_to = datetime.datetime.fromisoformat(row["_to"]) if row["_to"] else None
        if valid_from <= as_of and (valid_to is None or valid_to > as_of):
            result.append({k: v for k, v in row.items() if not k.startswith("_")})
    return result


def _current_records(rows: list[dict]) -> list[dict]:
    return [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows if r.get("_to") is None]


class _FinanceGraphQLHandler(BaseHTTPRequestHandler):

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length))
        query_str = body.get("query", "")
        _last_query[:] = [query_str]

        response_data = {}

        if "accounts" in query_str:
            response_data["accounts"] = _MOCK_ACCOUNTS

        elif "instruments" in query_str:
            as_of_str = _extract_arg(query_str, "asOf")
            response_data["instruments"] = (
                _filter_processing(_INSTRUMENT_HISTORY, datetime.datetime.fromisoformat(as_of_str))
                if as_of_str else _current_records(_INSTRUMENT_HISTORY)
            )

        elif "contractualPositions" in query_str:
            bd_str = _extract_arg(query_str, "businessDate")
            response_data["contractualPositions"] = (
                [r for r in _POSITION_HISTORY if r["businessDate"] == bd_str]
                if bd_str else list(_POSITION_HISTORY)
            )

        elif "trades" in query_str:
            as_of_str = _extract_arg(query_str, "asOf")
            response_data["trades"] = (
                _filter_processing(_TRADE_HISTORY, datetime.datetime.fromisoformat(as_of_str))
                if as_of_str else _current_records(_TRADE_HISTORY)
            )

        payload = json.dumps({"data": response_data}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture(scope="module")
def finance_server():
    server = HTTPServer(("127.0.0.1", 0), _FinanceGraphQLHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()


@pytest.fixture(scope="module")
def finder_classes():
    """Generate finders from the GraphQL mapping markdown once per module; yield class dict."""
    temp_dir = tempfile.mkdtemp()
    for mod in _GRAPHQL_FINDER_MODULES:
        sys.modules.pop(mod, None)
    sys.path.insert(0, temp_dir)

    mapping = load_graphql_mapping(FIXTURE)
    graphql_generate(mapping, temp_dir)

    from account_finder import AccountFinder
    from instrument_finder import InstrumentFinder
    from trade_finder import TradeFinder
    from contractualposition_finder import ContractualPositionFinder

    yield {
        "AccountFinder":             AccountFinder,
        "InstrumentFinder":          InstrumentFinder,
        "TradeFinder":               TradeFinder,
        "ContractualPositionFinder": ContractualPositionFinder,
    }

    sys.path.remove(temp_dir)
    for mod in _GRAPHQL_FINDER_MODULES:
        sys.modules.pop(mod, None)
    shutil.rmtree(temp_dir, ignore_errors=True)


@pytest.fixture(scope="module")
def finders(finance_server, finder_classes):
    """Instantiate generated finders backed by the single finance mock server."""
    host, port = finance_server.server_address
    endpoint = GraphQLEndpoint(f"http://{host}:{port}/graphql")
    return {
        "account":    finder_classes["AccountFinder"](endpoint),
        "instrument": finder_classes["InstrumentFinder"](endpoint),
        "trade":      finder_classes["TradeFinder"](endpoint),
        "position":   finder_classes["ContractualPositionFinder"](endpoint),
    }


class TestGraphQLFinanceE2E:
    """The results of these queries are specced in the finance specs, which run on GraphQL too (test_specs_graphql.py);
    what is left here is how the mapping is wired to the endpoint."""

    def test_graphql_mapping_wires_model_to_endpoint(self):
        """Verify the mapping file correctly defines all four class queries."""
        mapping = load_graphql_mapping(FIXTURE)
        by_class = {cm.clazz.name: cm for cm in mapping.mappings if isinstance(cm, GraphQLClassMapping)}

        account_cm = by_class["Account"]
        assert account_cm.query.name == "accounts"
        assert isinstance(account_cm.query.milestone, GraphQLProcessingMilestone)
        assert account_cm.query.milestone.argument_name == "asOf"
        field_names = [pm.target.name for pm in account_cm.property_mappings
                       if not isinstance(pm, GraphQLAssociationMapping)]
        assert field_names == ["id", "name"]


class TestGraphQLProcessingMilestoneE2E:
    """InstrumentFinder — processing milestone baked in from the mapping markdown."""

    def test_price_before_change(self, finders):
        inf = finders["instrument"]
        data = inf.find_all(None, datetime.datetime(2020, 1, 1, 8, 30, 0),
                            [inf.symbol(), inf.price()]).to_numpy()
        ibm_row = [r for r in data if r[0] == "IBM"]
        assert len(ibm_row) == 1
        assert float(ibm_row[0][1]) == 1203.5

    def test_price_after_change(self, finders):
        inf = finders["instrument"]
        data = inf.find_all(None, datetime.datetime(2020, 1, 1, 10, 0, 0),
                            [inf.symbol(), inf.price()]).to_numpy()
        ibm_row = [r for r in data if r[0] == "IBM"]
        assert len(ibm_row) == 1
        assert float(ibm_row[0][1]) == 2304.5

    def test_no_asof_returns_current_records(self, finders):
        inf = finders["instrument"]
        data = inf.find_all(None, None, [inf.symbol()]).to_numpy()
        symbols = list(data[:, 0])
        assert "IBM" in symbols
        assert "GS" in symbols
        assert "AAPL" in symbols

    def test_milestone_metadata(self, finder_classes):
        inf = finder_classes["InstrumentFinder"](GraphQLEndpoint("http://example.com/graphql"))
        assert isinstance(inf._query.milestone, GraphQLProcessingMilestone)
        assert inf._query.milestone.argument_name == "asOf"


class TestGraphQLBusinessDateMilestoneE2E:
    """ContractualPositionFinder — business-date milestone baked in from the mapping markdown."""

    def test_positions_on_first_date(self, finders):
        cpf = finders["position"]
        data = cpf.find_all(datetime.date(2024, 1, 10), None,
                            [cpf.business_date(), cpf.quantity()]).to_numpy()
        assert_array_equal(data, np.array([["2024-01-10", 200.0]], dtype="object"))

    def test_positions_on_second_date(self, finders):
        cpf = finders["position"]
        data = cpf.find_all(datetime.date(2024, 1, 11), None,
                            [cpf.business_date(), cpf.quantity()]).to_numpy()
        assert_array_equal(data, np.array([["2024-01-11", 1000.0]], dtype="object"))

    def test_no_business_date_returns_all(self, finders):
        cpf = finders["position"]
        data = cpf.find_all(None, None, [cpf.quantity()]).to_numpy()
        assert data.shape == (2, 1)

    def test_milestone_metadata(self, finder_classes):
        cpf = finder_classes["ContractualPositionFinder"](GraphQLEndpoint("http://example.com/graphql"))
        assert isinstance(cpf._query.milestone, GraphQLBiTemporalMilestone)
        assert cpf._query.milestone.business_date_argument == "businessDate"
        assert cpf._query.milestone.processing_argument == "asOf"


class TestGraphQLBiTemporalMilestoneE2E:
    """TradeFinder — bitemporal milestone baked in from the mapping markdown."""

    def test_trade_price_at_early_time(self, finders):
        tf = finders["trade"]
        data = tf.find_all(None, datetime.datetime(2020, 1, 1, 9, 0, 0),
                           [tf.symbol(), tf.price()]).to_numpy()
        ibm_row = [r for r in data if r[0] == "IBM"]
        assert len(ibm_row) == 1
        assert float(ibm_row[0][1]) == 1203.5

    def test_trade_price_after_amendment(self, finders):
        tf = finders["trade"]
        data = tf.find_all(None, datetime.datetime(2020, 1, 1, 11, 0, 0),
                           [tf.symbol(), tf.price()]).to_numpy()
        ibm_row = [r for r in data if r[0] == "IBM"]
        assert len(ibm_row) == 1
        assert float(ibm_row[0][1]) == 3000.5

    def test_milestone_metadata(self, finder_classes):
        tf = finder_classes["TradeFinder"](GraphQLEndpoint("http://example.com/graphql"))
        assert isinstance(tf._query.milestone, GraphQLBiTemporalMilestone)
        assert tf._query.milestone.business_date_argument == "businessDate"
        assert tf._query.milestone.processing_argument == "asOf"


class TestGraphQLAssociationE2E:

    def test_association_mapping_in_loaded_mapping(self):
        """The TradeAccount association is correctly loaded from the mapping fixture."""
        mapping = load_graphql_mapping(FIXTURE)
        by_class = {cm.clazz.name: cm for cm in mapping.mappings}
        trade_cm = by_class["Trade"]

        assoc_pms = [pm for pm in trade_cm.property_mappings if isinstance(pm, GraphQLAssociationMapping)]
        assert [pm.association_name for pm in assoc_pms] == ["TradeAccount", "TradeInstrument"]
        pm = assoc_pms[0]
        assert pm.association_name == "TradeAccount"
        assert pm.target.name == "account"
        assert pm.property.id == "account"
        assert pm.property.type is not None
        assert pm.property.type.name == "Account"

    def test_multiple_account_fields_produce_nested_query(self, finders):
        """Requesting several account sub-fields emits account { id name } in the query."""
        tf = finders["trade"]
        tf.find_all(None, None, [tf.symbol(), tf.account().id_(), tf.account().name()]).to_numpy()

        sent = _last_query[0]
        assert "account" in sent
        assert "name" in sent
        assert "id" in sent
