"""Tests of runner.py: the FinderResult and the steps that chain from it (filter, extend, group_by, join, concatenate, exists, to_view), and the dates and timeout it is run with."""
import datetime
from typing import Any

import numpy as np
import pandas as pd
import pytest

from datafinder import (
    count_all,
    DataFrame,
    DoubleAttribute,
    exists,
    FinderResult,
    IntegerAttribute,
    QueryRunnerBase,
    StringAttribute,
    ViewDefinition,
    ViewDefinitionError,
)
from datafinder.runner import (
    _DEFAULT_TIMEOUT_MS,
    convert_date_time,
    convert_inputs_and_select,
    convert_inputs_and_select_for_date_range,
    FinderResult,
)
from datafinder.sql_generator import to_sql
from datafinder.sql_query_builder import build_query_specification
from datafinder.typed_attributes import FloatAttribute, StringAttribute
from model.milestoning import MilestonedTable, ProcessingTemporalColumns, SingleBusinessDateColumn
from model.relational import (
    Alias,
    Column,
    ColumnWithJoin,
    ComparisonOperation,
    JoinKind,
    JoinOperation,
    JoinTreeNodeOperation,
    LogicalOperation,
    NamedRelation,
    NoOperation,
    NotOperation,
    OrderedQuerySpecification,
    QueryExpression,
    QuerySpecification,
    Relation,
    RelationExistsOperation,
    SortDirection,
    Table,
    Table as _OwnerTable,
    TableAlias,
    UnionOperation,
)
from model.view import View


# --- from test_runner.py


_OWNER_TRADES = _OwnerTable('trades', [])


_COLUMNS = [IntegerAttribute('Id', 'id', 'INT', _OWNER_TRADES)]  # a query selects at least one column: these tests are of something else


def _make_result() -> FinderResult:
    return FinderResult(None, None, [], Table("trades", []), NoOperation())


class TestFinderResultTimeout:

    def test_default_timeout_is_sixty_seconds_in_ms(self):
        result = _make_result()
        assert result._timeout_ms == 60_000

    def test_default_matches_module_constant(self):
        assert _DEFAULT_TIMEOUT_MS == 60_000

    def test_timeout_method_sets_value(self):
        result = _make_result().timeout(1000)
        assert result._timeout_ms == 1000

    def test_timeout_method_returns_self_for_chaining(self):
        result = _make_result()
        assert result.timeout(500) is result

    def test_timeout_accepts_sub_second_values(self):
        result = _make_result().timeout(100)
        assert result._timeout_ms == 100


class TestFindForDateRangeValidation:

    def _table(self):
        return Table("trades", [])

    _PDT = datetime.datetime(2024, 6, 1, 0, 0, 0)

    def test_none_processing_datetime_raises_for_a_table_with_processing_columns(self):
        """The other refusals of a date range are specced in error_specs (BUSINESS_RANGE_ERROR_FINDER_SPECS); this one needs a table with both a processing time and a range of business dates, which no spec has."""
        table = MilestonedTable("trades", [], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")))
        with pytest.raises(ValueError, match="needs a processing time"):
            convert_inputs_and_select_for_date_range(
                datetime.date(2024, 1, 1), datetime.date(2024, 12, 31),
                None, [], table, NoOperation())  # pyright: ignore[reportArgumentType]

    def test_no_processing_datetime_is_needed_for_a_single_business_date_table(self):
        table = MilestonedTable("trades", [], SingleBusinessDateColumn(Column("snapshot", "DATE")))
        result = convert_inputs_and_select_for_date_range(
            datetime.date(2024, 1, 1), datetime.date(2024, 12, 31), None, _COLUMNS, table, NoOperation())  # pyright: ignore[reportArgumentType]
        assert result.to_sql().endswith("WHERE t0.snapshot >= '2024-01-01' AND t0.snapshot <= '2024-12-31'")

    def test_valid_dates_returns_finder_result(self):
        result = convert_inputs_and_select_for_date_range(
            datetime.date(2024, 1, 1), datetime.date(2024, 12, 31),
            self._PDT, _COLUMNS, self._table(), NoOperation())
        assert isinstance(result, FinderResult)
        assert result._as_of.business_date == datetime.date(2024, 1, 1)
        assert result._as_of.business_date_to == datetime.date(2024, 12, 31)

    def test_string_dates_are_converted(self):
        result = convert_inputs_and_select_for_date_range(
            "2024-01-01", "2024-12-31", "2024-06-01 00:00:00", _COLUMNS, self._table(), NoOperation())
        assert result._as_of.business_date == datetime.date(2024, 1, 1)
        assert result._as_of.business_date_to == datetime.date(2024, 12, 31)


class TestConvertDateTime:
    """A processing date input keeps the precision it was given: a date stays a date, a datetime a datetime."""

    def test_datetime_string_is_a_datetime(self):
        result = convert_date_time("2024-06-01 10:30:00")
        assert result == datetime.datetime(2024, 6, 1, 10, 30)
        assert isinstance(result, datetime.datetime)

    def test_date_string_is_a_date(self):
        result = convert_date_time("2024-06-01")
        assert result == datetime.date(2024, 6, 1)
        assert not isinstance(result, datetime.datetime)

    def test_datetime_is_unchanged(self):
        dt = datetime.datetime(2024, 6, 1, 0, 0, 0)
        result = convert_date_time(dt)
        assert result == dt and isinstance(result, datetime.datetime)

    def test_date_is_unchanged(self):
        result = convert_date_time(datetime.date(2024, 6, 1))
        assert result == datetime.date(2024, 6, 1) and not isinstance(result, datetime.datetime)

    def test_midnight_datetime_stays_a_datetime(self):
        assert isinstance(convert_date_time("2024-06-01 00:00:00"), datetime.datetime)

    def test_find_all_keeps_a_date_processing_date(self):
        result = convert_inputs_and_select(None, "2024-06-01", _COLUMNS, Table("trades", []), NoOperation())
        assert result._as_of.processing_datetime == datetime.date(2024, 6, 1)
        assert not isinstance(result._as_of.processing_datetime, datetime.datetime)


class TestDistinct:

    def test_not_distinct_by_default(self):
        assert _make_result()._query.distinct is False

    def test_distinct_is_a_result_with_it_and_leaves_the_first_as_it_was(self):
        result = _make_result()
        distinct = result.distinct()
        assert distinct._query.distinct is True and result._query.distinct is False


class TestOffset:

    def test_offset_and_slice(self):
        assert _make_result().offset(3)._query.offset == 3
        sliced = _make_result().slice(2, 7)
        assert (sliced._query.offset, sliced._query.limit) == (2, 5)


class TestDuckDbTimeout:
    """DuckDbConnect.select() only builds the (unexecuted) query plan — the timeout can only
    fire once something actually materializes it, via to_pandas() or to_numpy()."""

    def _output(self, monkeypatch):
        import duckdb
        from datafinder_duckdb.duckdb_engine import DuckDbConnect
        import datafinder_duckdb.duckdb_engine as engine_module

        conn = duckdb.connect()

        monkeypatch.setattr(duckdb, 'connect', lambda *a, **kw: conn)
        monkeypatch.setattr(engine_module, 'to_sql',
                            lambda *a, **kw: "SELECT sum(i) FROM range(1000000000) t(i)")

        return DuckDbConnect.select(
            datetime.date(2024, 1, 1), datetime.datetime(2024, 1, 1, 0, 0, 0),
            [], Table("trades", []), NoOperation(), timeout_ms=1)

    def test_select_itself_does_not_execute_or_raise(self, monkeypatch):
        # No timeout here: select() must not touch the connection, just build the plan.
        self._output(monkeypatch)

    def test_to_numpy_raises_timeout_error(self, monkeypatch):
        with pytest.raises(TimeoutError, match="1ms"):
            self._output(monkeypatch).to_numpy()

    def test_to_pandas_raises_timeout_error(self, monkeypatch):
        with pytest.raises(TimeoutError, match="1ms"):
            self._output(monkeypatch).to_pandas()


def _view() -> View:
    return View("trades_v", "reporting", Table("trades", []), [Alias(Column("sym", "VARCHAR", _OWNER_TRADES), "symbol")])


class _Rows(DataFrame):
    FRAME = pd.DataFrame({"symbol": ["AAPL"]})
    ARRAY = np.array([["AAPL"]], dtype=object)

    def to_pandas(self) -> pd.DataFrame:
        return self.FRAME

    def to_numpy(self) -> np.ndarray:
        return self.ARRAY


class TestViewOnARunner:
    """A runner makes a view and reads it: ``ddl`` and ``create_or_replace`` write and run the statements that create it, ``select_view`` only reads. The
    SQL of each engine's view is specced (``trade_view``); what is checked here is what no query can show."""

    @pytest.fixture
    def runner(self):
        """A runner that records what it is asked to run, and gives rows for a read."""
        calls = []
        QueryRunnerBase.clear()

        class RecordingRunner(QueryRunnerBase):
            @staticmethod
            def execute_ddl(statements):
                calls.append(("run", statements))

            @staticmethod
            def read_view(view, order_by=None, timeout_ms=_DEFAULT_TIMEOUT_MS):
                calls.append(("read", view, order_by, timeout_ms))
                return _Rows()

        yield RecordingRunner, calls
        QueryRunnerBase.clear()

    def test_the_ddl_of_a_view_is_its_own_create_view_and_the_to_sql(self):
        assert ViewDefinition("trades_v", "reporting", Table("trades", []), _view().projection).to_sql() == (
            'CREATE OR REPLACE VIEW reporting.trades_v AS SELECT t0.sym AS "symbol" FROM trades AS t0')

    def test_a_runner_with_no_dialect_writes_the_generic_ddl(self):
        assert QueryRunnerBase.ddl(_view())[-1] == (
            'CREATE OR REPLACE VIEW "reporting"."trades_v" AS SELECT t0.sym AS "symbol" FROM trades AS t0')

    def test_to_sql_can_be_transpiled(self):
        assert "`symbol`" in ViewDefinition("trades_v", "reporting", Table("trades", []), _view().projection).to_sql(dialect="databricks")

    def test_writing_the_ddl_runs_nothing(self, runner):
        recording, calls = runner
        recording.ddl(_view())
        assert calls == []

    def test_create_or_replace_runs_the_ddl(self, runner):
        recording, calls = runner
        view = _view()
        recording.create_or_replace(view)
        assert calls == [("run", recording.ddl(view))]

    def test_reading_the_rows_of_a_view_does_not_create_it(self, runner):
        recording, calls = runner
        view = _view()
        assert recording.select_view(view, ["symbol"], 250).to_pandas() is _Rows.FRAME
        assert calls == [("read", view, ["symbol"], 250)]

    def test_a_read_orders_by_the_columns_of_the_view_only(self, runner):
        recording, calls = runner
        with pytest.raises(ValueError, match="Unknown view columns"):
            recording.select_view(_view(), ["nope"])
        assert calls == []

    def test_a_runner_that_does_not_support_views_says_so(self):
        with pytest.raises(NotImplementedError):
            QueryRunnerBase.create_or_replace(_view())
        with pytest.raises(NotImplementedError):
            QueryRunnerBase.select_view(_view())


def _trades() -> FinderResult:
    table = Table("trades", [("ACCOUNT", "VARCHAR"), ("SYM", "VARCHAR"), ("PRICE", "DOUBLE")])
    account = StringAttribute("Account", "ACCOUNT", "VARCHAR", table)
    sym = StringAttribute("Sym", "SYM", "VARCHAR", table)
    price = DoubleAttribute("Price", "PRICE", "DOUBLE", table)
    return FinderResult(None, None, [account.alias("account"), sym.alias("sym"), price.alias("price")], table, NoOperation())


def test_a_column_of_a_row_that_is_not_there_says_which_are():
    with pytest.raises(AttributeError, match="account"):
        _trades().filter(lambda r: r.prise > 1.0)


def test_a_row_is_read_and_not_changed():
    """The row a step is given is read-only: an assignment to a column is refused, and says to use extend() to add one."""
    def assign(row) -> Any:
        row.price = 1.0
        return row.price > 1.0

    with pytest.raises(AttributeError, match=r"^A row is read, not changed: use extend\(\) to add a column$"):
        _trades().filter(assign)


def test_a_condition_is_a_function_of_a_row():
    trades = _trades()
    with pytest.raises(TypeError, match="function of a row"):
        trades.filter(trades["price"] > 1.0)
    with pytest.raises(TypeError, match="function of a row"):
        trades.extend(double=trades["price"] * 2.0)


def test_the_columns_of_an_aggregated_step_are_the_keys_then_the_aggregates():
    trades = _trades()
    assert trades.group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum()).columns() == ["account", "total"]
    assert trades.aggregate(total=lambda r: r.price.sum()).columns() == ["total"]


def test_a_group_by_key_is_read_from_the_row_so_a_missing_column_says_which_are():
    with pytest.raises(AttributeError, match="account"):
        _trades().group_by(lambda r: r.acount)


def test_group_by_of_finder_attributes_is_the_result_as_before():
    trades = _trades()
    table = trades._table
    account = StringAttribute("Account", "ACCOUNT", "VARCHAR", table)
    grouped = FinderResult(None, None, [account, DoubleAttribute("Price", "PRICE", "DOUBLE", table).sum()], table, NoOperation())
    assert grouped.group_by(account)._query.group_by == [account] and grouped._query.group_by == []


# --- from test_query_steps.py
# The steps written after a query (order, offset, limit, distinct) in the order they were written: a step that comes next in a SELECT's
# order is folded into the SELECT before it, and one that comes before is a SELECT over it.

_TABLE = Table("accounts", [("ID", "INT"), ("NAME", "VARCHAR")])


_ID = IntegerAttribute("Id", "ID", "INT", _TABLE)


_NAME = StringAttribute("Name", "NAME", "VARCHAR", _TABLE)


def _rows(*columns) -> FinderResult:
    return FinderResult(None, None, list(columns) or [_ID, _NAME], _TABLE, NoOperation())


def _selects(result: FinderResult) -> int:
    return result.to_sql().count("SELECT")


def test_a_step_leaves_the_result_it_is_written_after_as_it_was():
    rows = _rows()
    rows.order_by(_ID.ascending()).limit(2)
    assert rows.to_sql() == "SELECT t0.ID AS \"Id\",t0.NAME AS \"Name\" FROM accounts AS t0"
    assert rows.limit(1).to_sql().endswith("LIMIT 1") and rows.limit(2).to_sql().endswith("LIMIT 2")


def test_a_result_is_a_query_specification_and_a_step_gives_another():
    rows = _rows()
    taken = rows.order_by(_ID.ascending()).limit(3)
    assert isinstance(rows._query, OrderedQuerySpecification) and isinstance(taken._query, OrderedQuerySpecification)
    assert taken._query is not rows._query and taken._query.limit == 3 and [s.direction.name for s in taken._query.order_by] == ["ASC"]


def test_the_sql_of_a_result_is_the_same_each_time_it_is_asked_for():
    result = _rows().limit(3).order_by(_ID.descending())
    assert result.to_sql() == result.to_sql()


def test_a_sort_by_a_column_of_the_result_before_reads_what_that_result_shows():
    rows = _rows()
    ordered = rows.order_by(rows["id"].descending())
    assert _selects(ordered) == 1 and ordered.to_sql().endswith("ORDER BY t0.ID DESC NULLS LAST")


def test_a_sort_by_a_column_of_a_step_over_rows_taken_is_a_sort_of_that_step():
    taken = _rows().limit(3)
    ordered = taken.order_by(taken["id"].descending())
    assert _selects(ordered) == 2 and ordered.to_sql().endswith("ORDER BY t0.id DESC NULLS LAST")


def test_a_result_read_twice_in_a_join_is_two_relations():
    left = _rows(_ID.alias("l_id"))
    right = _rows(_ID.alias("r_id"))
    sql = left.join(right, lambda a, b: a.l_id == b.r_id, how="inner").to_sql()
    assert sql.count("accounts AS") == 2 and "t1" in sql and "t2" in sql


def test_steps_of_a_result_that_is_read_by_a_step_are_folded_inside_it():
    taken = _rows().limit(3).order_by(_ID.descending())
    sql = taken.filter(lambda r: r.id > 1).to_sql()
    assert sql.count("SELECT") == 3 and "LIMIT 3) AS" in sql and sql.endswith("WHERE t0.id > 1")


def test_group_by_and_having_apply_to_the_rows_a_finder_reads_and_so_come_first():
    grouped = _rows(_NAME, count_all()).group_by(_NAME).having(count_all() > 1).limit(2)
    assert grouped.to_sql().endswith("GROUP BY t0.NAME HAVING COUNT(*) > 1 LIMIT 2")
    with pytest.raises(ValueError, match="having applies to the rows a finder reads"):
        _rows(_NAME, count_all()).group_by(_NAME).order_by(_NAME.ascending()).having(count_all() > 1)


def test_the_arguments_a_runner_is_given_say_the_same_sql_as_the_result_does():
    union = _rows(_ID).concatenate(_rows(_ID), all=True)
    taken = union.order_by(union["id"].descending()).limit(3)
    result = taken.order_by(taken["id"].ascending())
    q, a = result._query, result._as_of
    assert to_sql(a.business_date, a.processing_datetime, q.columns, q.table, q.filter, list(q.order_by), list(q.group_by), q.limit) \
        == result.to_sql()


def test_the_dates_a_query_reads_as_of_are_part_of_it_and_a_step_keeps_them():
    day = datetime.date(2024, 1, 2)
    rows = FinderResult(day, None, [_ID], _TABLE, NoOperation()).order_by(_ID.ascending()).limit(1)
    assert rows._as_of.business_date == day and rows._as_of.filter is None   # a table with no milestoning adds nothing


# --- from test_join.py
# join: the rows of two results put together, as pandas, polars and ibis have it: a condition that is a function
# of a row of each, and the kind of join as ``how``.

def _results() -> tuple[FinderResult, FinderResult]:
    trades = Table("trades", [("ACCOUNT", "VARCHAR"), ("SYM", "VARCHAR"), ("PRICE", "DOUBLE")])
    accounts = Table("accounts", [("ID", "VARCHAR"), ("NAME", "VARCHAR")])
    left = FinderResult(None, None, [StringAttribute("Account", "ACCOUNT", "VARCHAR", trades).alias("account"),
                                     StringAttribute("Sym", "SYM", "VARCHAR", trades).alias("sym"),
                                     DoubleAttribute("Price", "PRICE", "DOUBLE", trades).alias("price")], trades, NoOperation())
    right = FinderResult(None, None, [StringAttribute("Id", "ID", "VARCHAR", accounts).alias("id"),
                                      StringAttribute("Name", "NAME", "VARCHAR", accounts).alias("name")], accounts, NoOperation())
    return left, right


def test_how_is_required_as_a_join_has_no_default_kind():
    trades, accounts = _results()
    with pytest.raises(TypeError, match="how"):
        trades.join(accounts, lambda t, a: t.account == a.id)  # pyright: ignore[reportCallIssue]


def test_the_columns_of_a_join_are_the_columns_of_both():
    trades, accounts = _results()
    assert trades.join(accounts, lambda t, a: t.account == a.id, how="inner").columns() == ["account", "sym", "price", "id", "name"]


def test_the_model_of_a_join_is_a_query_of_the_left_with_a_join_to_the_right():
    trades, accounts = _results()
    alias = trades.join(accounts, lambda t, a: t.account == a.id, how="left")._table
    assert isinstance(alias, TableAlias) and isinstance(alias.relation, QuerySpecification)
    query = alias.relation
    (join,) = query.joins
    assert isinstance(join, JoinOperation) and join.kind is JoinKind.LEFT and isinstance(join.operation, ComparisonOperation)
    assert isinstance(query.table, TableAlias) and isinstance(join.target, TableAlias)
    assert len(query.columns) == len(query.table.columns) + len(join.target.columns) == 5


def test_a_column_of_a_row_that_is_not_there_says_which_are_join():
    trades, accounts = _results()
    with pytest.raises(AttributeError, match="id"):
        trades.join(accounts, lambda t, a: t.account == a.account, how="inner")


# --- from test_union.py
# A union of query expressions, and ``concatenate``, which gives the union of two results as a result.

def _select(columns):
    return build_query_specification(None, None, columns, _TABLE, NoOperation())


def _result(columns, op=None):
    return FinderResult(None, None, columns, _TABLE, op if op is not None else NoOperation())


def test_a_union_is_a_query_expression_and_not_a_single_select():
    union = UnionOperation(_select([_NAME]), _select([_NAME]))
    assert isinstance(union, QueryExpression) and not isinstance(union, QuerySpecification)
    assert union.all is False
    assert UnionOperation(_select([_NAME]), _select([_NAME]), all=True).all is True


def test_the_two_sides_of_a_union_have_the_same_columns():
    with pytest.raises(ValueError, match="same columns"):
        UnionOperation(_select([_NAME]), _select([_NAME, _ID]))


def test_each_select_of_a_union_has_aliases_of_its_own():
    union = _result([_NAME]).concatenate(_result([_NAME]))
    ordered = union.order_by(union["name"].ascending()).limit(1)
    sql = _result([_NAME]).concatenate(ordered, all=True).to_sql()
    aliases = [part.split(" ")[0] for part in sql.split(" AS ")[1:]]
    defined = [alias for alias in aliases if alias.startswith("t")]
    assert len(defined) == len(set(defined))


def test_concatenating_does_not_change_the_results_it_is_made_from():
    left, right = _result([_NAME]), _result([_NAME])
    left.concatenate(right)
    assert left.to_sql() == 'SELECT t0.NAME AS "Name" FROM accounts AS t0'
    table = left.concatenate(right)._table
    assert isinstance(table, TableAlias) and isinstance(table.relation, UnionOperation)


def test_the_columns_of_a_union_are_those_of_its_left_side():
    union = UnionOperation(_select([_NAME, _ID]), _select([_NAME, _ID]))
    assert isinstance(union, Relation) and not isinstance(union, NamedRelation)
    assert list(union.columns) == [_NAME, _ID]


def test_a_result_of_concatenate_reads_from_an_alias_of_the_union():
    from model.relational import TableAlias
    result = _result([_NAME]).concatenate(_result([_NAME]))
    assert isinstance(result._table, TableAlias) and isinstance(result._table.relation, UnionOperation)
    assert result._table.name.startswith("relation")


def test_the_columns_of_a_union_have_the_types_of_what_the_results_show():
    from datafinder import constant
    from model.relational import Alias
    first = _result([_NAME, Alias(_ID * 2, "doubled"), Alias(_ID / 2, "half"), Alias(_NAME.length(), "size"),
                     Alias(_ID.sum(), "total"), Alias(constant(1.5), "rate"), Alias(_NAME.upper(), "loud")])
    union = first.concatenate(first, all=True)
    # each column of the union is an attribute of the type of what the results show, so a query over the union compares
    # and does arithmetic as that type
    expected = {"name": (StringAttribute, "VARCHAR"), "doubled": (IntegerAttribute, "BIGINT"),
                "half": (DoubleAttribute, "DOUBLE"), "size": (IntegerAttribute, "BIGINT"),
                "total": (IntegerAttribute, "BIGINT"), "rate": (DoubleAttribute, "DOUBLE"),
                "loud": (StringAttribute, "VARCHAR")}
    assert union.columns() == list(expected)
    for name, (kind, db_type) in expected.items():
        assert isinstance(union[name], kind), name
        assert union[name].column().type == db_type, name


def test_typed_attribute_chooses_the_class_of_a_database_type():
    from datafinder.typed_attributes import (
        BooleanAttribute, DateAttribute, DateTimeAttribute, DecimalAttribute, typed_attribute)
    for db_type, kind in (("INT", IntegerAttribute), ("bigint", IntegerAttribute), ("DOUBLE", DoubleAttribute),
                          ("DECIMAL(10, 2)", DecimalAttribute), ("DATE", DateAttribute),
                          ("TIMESTAMP WITH TIME ZONE", DateTimeAttribute), ("BOOLEAN", BooleanAttribute),
                          ("VARCHAR", StringAttribute), ("SOMETHING ELSE", StringAttribute)):
        attribute = typed_attribute("x", db_type, _TABLE)
        assert type(attribute) is kind, db_type
        assert attribute.display_name() == "x" and attribute.column().type == db_type and attribute.owner() is _TABLE


# --- from test_exists.py
# exists: a condition of a result that holds when another result has a row meeting a condition, in a
# ``filter``, as SQL's ``EXISTS``. ``~exists`` is ``NOT EXISTS``.


def test_the_model_of_exists_is_a_condition_over_a_relation_that_negates_with_not():
    trades, accounts = _results()
    seen = []
    trades.filter(lambda t: seen.append(exists(accounts, lambda a: a.id == t.account)) or seen[0])
    (found,) = seen
    assert isinstance(found, RelationExistsOperation) and isinstance(~found, NotOperation)
    assert isinstance(found & found, LogicalOperation)


def test_a_column_the_other_result_does_not_have_says_which_are():
    trades, accounts = _results()
    with pytest.raises(AttributeError, match="id"):
        exists(accounts, lambda a: a.nope == 1)


# --- from test_finder_result_to_view.py
# FinderResult.to_view: a find_all query with no dates becomes a view, and what a view cannot hold is rejected.

_OWNER_VT_PLAIN = _OwnerTable('vt.plain', [])


_OWNER_VT_TRADES = _OwnerTable('vt.trades', [])


def _processing(name):
    return MilestonedTable(name, [], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")))


def _symbol():
    return StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_VT_TRADES)


def _account_name(child=None):
    child = child if child is not None else _processing("vt.account")
    join = JoinOperation.on_keys("Account", child, Column("account_id", "INT", _OWNER_VT_TRADES), Column("id", "INT", child), JoinKind.LEFT)
    return StringAttribute("Account Name", "name", "VARCHAR", child, JoinTreeNodeOperation(join))


def _query(columns, op=None, table=None) -> FinderResult:
    """What find_all(columns, op) returns."""
    return FinderResult(None, None, columns, table or _processing("vt.trades"), op or NoOperation())


def test_columns_are_named_after_their_display_names_in_snake_case():
    view = _query([_symbol(), _account_name()]).to_view("v", "reporting")
    assert view.column_names() == ["symbol", "account_name", "in_z", "out_z"]


def test_a_projection_is_required():
    with pytest.raises(ViewDefinitionError, match="at least one"):
        _query([]).to_view("v", "reporting")


def test_a_join_that_cannot_be_anchored_is_rejected_when_the_view_is_defined():
    business_dated = MilestonedTable("vt.rate", [], SingleBusinessDateColumn(Column("rate_date", "DATE")))
    with pytest.raises(ViewDefinitionError, match="no business date to anchor"):
        _query([_symbol(), _account_name(business_dated)]).to_view("v", "reporting")


def test_a_non_milestoned_root_gets_no_validity_columns():
    plain = Table("vt.plain", [])
    view = _query([StringAttribute("Name", "name", "VARCHAR", _OWNER_VT_PLAIN)], table=plain).to_view("v", "reporting")
    assert view.column_names() == ["name"]
