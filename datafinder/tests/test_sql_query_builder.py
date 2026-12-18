"""The query builder: the predicates it builds for milestoned tables (``sql_query_builder``), shown as the SQL they are written as."""
import datetime

import pytest

from datafinder import IntegerAttribute, to_sql
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_milestoning_filter_operation
from datafinder.sql_strings import needs_parentheses, to_sql_string
from model.relational import Column, LogicalOperation, LogicalOperator, NoOperation, Table, Table as _OwnerTable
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

