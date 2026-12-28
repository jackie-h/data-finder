"""Tests of attribute.py: the owner of a column, the order of a window, and where a missing value sorts."""
import pytest

from datafinder import IntegerAttribute, StringAttribute
from datafinder import build_query_specification
from datafinder.sql_generator import query_sql_to_string
from model.relational import Column, NoOperation, SortDirection, Table, TableAlias, WindowFunction


# --- from test_column_owner.py
# An attribute's column belongs to a relation, which is given as the relation: a name does not stand for one.

_TABLE = Table("accounts", [("ID", "INT"), ("NAME", "VARCHAR")])


def test_an_attribute_takes_the_relation_that_owns_its_column():
    attribute = StringAttribute("Name", "NAME", "VARCHAR", _TABLE)
    assert attribute.owner() is _TABLE and attribute.column().owner is _TABLE
    assert query_sql_to_string(build_query_specification(None, None, [attribute], _TABLE, NoOperation())) == 'SELECT t0.NAME AS "Name" FROM accounts AS t0'


def test_an_attribute_cannot_be_given_a_name_as_its_owner():
    with pytest.raises(TypeError, match="owned by a Relation"):
        StringAttribute("Name", "NAME", "VARCHAR", "accounts")  # pyright: ignore[reportArgumentType]


def test_attributes_of_tables_with_the_same_name_share_an_alias():
    # the finders name the table they read with a Table of its own, which is the same relation as the root by its name
    other = Table("accounts", [])
    sql = query_sql_to_string(build_query_specification(None, None, [IntegerAttribute("Id", "ID", "INT", _TABLE), StringAttribute("Name", "NAME", "VARCHAR", other)],
                 _TABLE, NoOperation()))
    assert sql == 'SELECT t0.ID AS "Id",t0.NAME AS "Name" FROM accounts AS t0'


def test_a_table_is_written_by_its_qualified_name():
    from model.relational import Database, Schema
    schema = Schema("vt", Database("db"))
    table = Table("trades", [("ID", "INT")], schema)
    attribute = IntegerAttribute("Id", "ID", "INT", table)
    assert query_sql_to_string(build_query_specification(None, None, [attribute], table, NoOperation())) == 'SELECT t0.ID AS "Id" FROM vt.trades AS t0'


def test_the_planner_names_each_relation_it_reads_with_a_table_alias():
    from datafinder.sql_planner import plan_query
    from datafinder.sql_query_builder import build_query_specification
    query = build_query_specification(None, None, [StringAttribute("Name", "NAME", "VARCHAR", _TABLE)], _TABLE, NoOperation())
    planned = plan_query(query)
    assert isinstance(planned.table, TableAlias)
    assert (planned.table.name, getattr(planned.table.relation, "name", None)) == ("t0", "accounts")


def test_reading_a_column_that_belongs_to_no_relation_is_a_clear_error():
    orphan = Column("ID", "INT")
    with pytest.raises(ValueError, match="Column 'ID' has no owner"):
        query_sql_to_string(build_query_specification(None, None, [orphan], _TABLE, NoOperation()))


# --- from test_window_order.py
# rank, qcut and shift with no ``order_by`` order by the column itself. The results are in the window specs of
# companies_missing_category; this tests what no spec can: the error for a direction given twice, and what ``over`` keeps.

_ID = IntegerAttribute("Id", "ID", "INTEGER", Table("t", []))


def _window(operation):
    assert operation.window is not None
    return operation.window


def test_rank_without_an_order_is_by_the_column_ascending():
    (key,) = _window(_ID.rank()).order_by
    assert key.direction == _ID.ascending().direction


def test_ascending_false_is_by_the_column_descending():
    (key,) = _window(_ID.rank(ascending=False)).order_by
    assert key.direction == _ID.descending().direction


def test_over_without_an_order_keeps_the_order_of_the_function():
    ranked = _ID.rank(ascending=False).over(partition_by=[_ID])
    assert ranked.function == WindowFunction.RANK and len(_window(ranked).order_by) == 1
    assert _window(ranked).order_by[0].direction == _ID.descending().direction


# --- from test_sort_nulls.py
# Where a sort puts a missing value: the smallest value's place by default, as Legend's databases have it, or as ``nulls`` says.

_TABLE_sort_nulls = Table("t", [("id", "INT"), ("category", "VARCHAR")])


_ID_sort_nulls = IntegerAttribute("Id", "id", "INT", _TABLE_sort_nulls, nullable=False)


_CATEGORY = StringAttribute("Category", "category", "VARCHAR", _TABLE_sort_nulls)


def _sql(*sorts) -> str:
    return query_sql_to_string(build_query_specification(None, None, [_ID_sort_nulls, _CATEGORY], _TABLE_sort_nulls, NoOperation(), order_by=list(sorts)))


def test_a_missing_value_is_the_smallest_by_default():
    assert _CATEGORY.ascending().nulls_first is True
    assert _CATEGORY.descending().nulls_first is False


@pytest.mark.parametrize("make,nulls,first", [
    (lambda a, nulls: a.ascending(nulls=nulls), "last", False),
    (lambda a, nulls: a.ascending(nulls=nulls), "first", True),
    (lambda a, nulls: a.descending(nulls=nulls), "last", False),
    (lambda a, nulls: a.descending(nulls=nulls), "first", True),
])
def test_nulls_says_where_a_missing_value_goes(make, nulls, first):
    assert make(_CATEGORY, nulls).nulls_first is first


@pytest.mark.parametrize("method", ["ascending", "descending"])
def test_nulls_is_first_or_last(method):
    with pytest.raises(ValueError, match="'first' or 'last'"):
        getattr(_CATEGORY, method)(nulls="middle")


def test_the_sql_says_where_a_missing_value_goes_every_time():
    assert _sql(_CATEGORY.ascending()).endswith("ORDER BY t0.category ASC NULLS FIRST")
    assert _sql(_CATEGORY.descending()).endswith("ORDER BY t0.category DESC NULLS LAST")
    assert _sql(_CATEGORY.ascending(nulls="last")).endswith("ORDER BY t0.category ASC NULLS LAST")
    assert _sql(_CATEGORY.descending(nulls="first")).endswith("ORDER BY t0.category DESC NULLS FIRST")


def test_a_column_that_cannot_be_missing_and_an_aggregate_say_it_too():
    assert _sql(_ID_sort_nulls.ascending()).endswith("ORDER BY t0.id ASC NULLS FIRST")
    assert query_sql_to_string(build_query_specification(None, None, [_ID_sort_nulls.count()], _TABLE_sort_nulls, NoOperation(), order_by=[_ID_sort_nulls.count().descending()])).endswith("ORDER BY COUNT(t0.id) DESC NULLS LAST")
    assert query_sql_to_string(build_query_specification(None, None, [_ID_sort_nulls.sum()], _TABLE_sort_nulls, NoOperation(), order_by=[_ID_sort_nulls.sum().descending()])).endswith("ORDER BY SUM(t0.id) DESC NULLS LAST")


def test_the_direction_is_what_it_was():
    assert _CATEGORY.ascending(nulls="last").direction == SortDirection.ASC
    assert _CATEGORY.descending(nulls="first").direction == SortDirection.DESC
