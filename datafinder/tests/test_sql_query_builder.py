"""The query builder: the predicates it builds for milestoned tables (``sql_query_builder``), shown as the SQL they are written as."""
import datetime

import pytest

from datafinder import IntegerAttribute, to_sql
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_milestoning_filter_operation
from datafinder.sql_strings import needs_parentheses, sql_condition_to_string
from model.relational import Column, Table, LogicalOperation, LogicalOperator, NoOperation
from model.relational import Table as _OwnerTable
_OWNER_T = _OwnerTable('t', [])
_OWNER_TRADES = _OwnerTable('trades', [])



class TestNullEndMilestoning:

    def _make_milestoned_table(self, infinite_datetime=None):
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable
        start_col = Column("in_z", "TIMESTAMP")
        end_col = Column("out_z", "TIMESTAMP")
        mc = ProcessingTemporalColumns(start_col, end_col, processing_infinite_datetime=infinite_datetime)
        table = MilestonedTable("trades", [], mc)
        return table

    def test_finite_infinite_datetime_produces_no_is_null(self):
        table = self._make_milestoned_table(infinite_datetime="9999-12-31 23:59:59")
        dt = datetime.datetime(2024, 6, 1, 12, 0, 0)
        op = build_milestoning_filter_operation(None, dt, table)
        assert op is not None
        sql = sql_condition_to_string(plan_condition(op))
        assert "IS NULL" not in sql
        assert "out_z" in sql

    def test_null_infinite_datetime_produces_is_null_clause(self):
        table = self._make_milestoned_table(infinite_datetime=None)
        dt = datetime.datetime(2024, 6, 1, 12, 0, 0)
        op = build_milestoning_filter_operation(None, dt, table)
        assert op is not None
        sql = sql_condition_to_string(plan_condition(op))
        assert "IS NULL" in sql
        assert "out_z" in sql

    def test_null_infinite_datetime_uses_or_between_gt_and_is_null(self):
        table = self._make_milestoned_table(infinite_datetime=None)
        dt = datetime.datetime(2024, 6, 1, 12, 0, 0)
        op = build_milestoning_filter_operation(None, dt, table)
        assert op is not None
        sql = sql_condition_to_string(plan_condition(op))
        assert " OR " in sql
        gt_pos = sql.index("out_z >")
        or_pos = sql.index(" OR ")
        null_pos = sql.index("IS NULL")
        assert gt_pos < or_pos < null_pos

    def test_to_sql_with_null_end_contains_is_null(self):
        table = self._make_milestoned_table(infinite_datetime=None)
        from datafinder.typed_attributes import DateTimeAttribute as DTA
        attr = DTA("start_at", "in_z", "TIMESTAMP", _OWNER_TRADES)
        dt = datetime.datetime(2024, 6, 1, 12, 0, 0)
        sql = to_sql(None, dt, [attr], table, NoOperation())
        assert "IS NULL" in sql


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

    def test_date_is_a_date_literal(self):
        sql = self._sql(datetime.date(2017, 6, 11))
        assert "in_z <= '2017-06-11'" in sql
        assert "out_z > '2017-06-11'" in sql
        assert "00:00:00" not in sql

    def test_datetime_is_a_timestamp_literal(self):
        sql = self._sql(datetime.datetime(2017, 6, 11, 10, 30, 0))
        assert "in_z <= '2017-06-11 10:30:00'" in sql
        assert "out_z > '2017-06-11 10:30:00'" in sql

    def test_midnight_datetime_is_still_a_timestamp_literal(self):
        sql = self._sql(datetime.datetime(2017, 6, 11, 0, 0, 0))
        assert "in_z <= '2017-06-11 00:00:00'" in sql

    def test_date_on_a_joined_milestoned_table(self):
        op = build_milestoning_filter_operation(None, datetime.date(2017, 6, 11), self._table())
        assert op is not None
        sql = sql_condition_to_string(plan_condition(op))
        assert "'2017-06-11'" in sql and "00:00:00" not in sql

    def test_datetime_attribute_compares_with_a_date(self):
        from datafinder.typed_attributes import DateTimeAttribute as DTA
        attr = DTA("start_at", "in_z", "TIMESTAMP", _OWNER_TRADES)
        for op, text in ((attr <= datetime.date(2017, 6, 11), "<="), (attr > datetime.date(2017, 6, 11), ">"),
                         (attr == datetime.date(2017, 6, 11), "=")):
            assert f" {text} '2017-06-11'" in sql_condition_to_string(plan_condition(op))
