"""The query builder: the predicates it builds for milestoned tables (``sql_query_builder``), shown as the SQL they are written as."""
import datetime


from datafinder import to_sql
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_milestoning_filter_operation
from datafinder.sql_strings import to_sql_string
from model.relational import Column, NoOperation, Table as _OwnerTable
_OWNER_T = _OwnerTable('t', [])
_OWNER_TRADES = _OwnerTable('trades', [])



class TestProcessingDateRendering:
    """A processing date renders as a date literal, a processing datetime as a timestamp literal."""

    def _table(self):
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable
        mc = ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                                       processing_infinite_datetime="9999-12-31 23:59:59")
        return MilestonedTable("trades", [], mc)

    def _sql(self, processing):
        from datafinder.typed_attributes import DateTimeAttribute as DTA
        return to_sql(None, processing, [DTA("start_at", "in_z", "TIMESTAMP", _OWNER_TRADES)], self._table(), NoOperation())

    def test_date_on_a_joined_milestoned_table(self):
        op = build_milestoning_filter_operation(None, datetime.date(2017, 6, 11), self._table())
        assert op is not None
        sql = to_sql_string(plan_condition(op))
        assert "'2017-06-11'" in sql and "00:00:00" not in sql



# --- the steps of a query
# Steps that say the same are one step: specced in finance_specs (the_same_dated_navigation_written_twice_is_one_join) and in
# milestoned_union_specs. What a finder query cannot show is the steps that are never merged.

def _step(parent=None, *, date=None, kwargs=None, filtered=False):
    from model.relational import JoinKind, JoinOperation, JoinTreeNodeOperation, Table
    target = Table('accounts', [])
    join = JoinOperation.on_keys('accounts', target, Column('id', 'INT', _OWNER_T), Column('t_id', 'INT', target), JoinKind.LEFT)
    if kwargs is not None:
        join.filter_kwargs = kwargs
    if filtered:
        join.filter = NoOperation()
    return JoinTreeNodeOperation(join, parent, many=True, optional=True, business_date=date)


def test_steps_that_say_the_same_are_one_step():
    from datafinder.sql_query_builder import _Steps
    steps = _Steps()
    first = _step(date=datetime.date(2024, 1, 1))
    assert steps.of(_step(date=datetime.date(2024, 1, 1))) is steps.of(first)


def test_steps_given_other_dates_are_two_steps():
    from datafinder.sql_query_builder import _Steps
    steps = _Steps()
    assert steps.of(_step(date=datetime.date(2024, 1, 1))) is not steps.of(_step(date=datetime.date(2024, 1, 2)))


def test_a_filtered_step_is_only_itself():
    from datafinder.sql_query_builder import _Steps
    steps = _Steps()
    first, second = _step(filtered=True), _step(filtered=True)
    assert steps.of(first) is first and steps.of(second) is second


def test_values_that_cannot_be_compared_are_two_steps():
    from datafinder.sql_query_builder import _Steps
    steps = _Steps()
    first, second = _step(kwargs={'names': ['a']}), _step(kwargs={'names': ['a']})
    assert steps.of(first) is first and steps.of(second) is second
