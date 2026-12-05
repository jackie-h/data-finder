"""The SQL strings: how a resolved condition or expression is written (``sql_strings``)."""
import datetime

import pytest

from datafinder import IntegerAttribute, to_sql
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_milestoning_filter_operation
from datafinder.sql_strings import needs_parentheses, sql_condition_to_string
from model.relational import Column, Table, LogicalOperation, LogicalOperator
from model.relational import Table as _OwnerTable
_OWNER_T = _OwnerTable('t', [])


class TestNeedsParentheses:
    """A nested logical operation is parenthesised only when its operator differs from its parent's."""

    @staticmethod
    def _cmp(n):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_T)
        return attr.eq(n)

    @classmethod
    def _op(cls, left, operator, right):
        return LogicalOperation(left, operator, right)

    @pytest.mark.parametrize("parent_operator", [LogicalOperator.AND, LogicalOperator.OR])
    def test_same_operator_needs_none_on_either_side(self, parent_operator):
        a, b, c = self._cmp(1), self._cmp(2), self._cmp(3)
        nested = self._op(a, parent_operator, b)
        assert not needs_parentheses(self._op(nested, parent_operator, c), nested)
        assert not needs_parentheses(self._op(c, parent_operator, nested), nested)

    @pytest.mark.parametrize("parent_operator,child_operator", [
        (LogicalOperator.AND, LogicalOperator.OR), (LogicalOperator.OR, LogicalOperator.AND)])
    def test_different_operator_needs_them_on_either_side(self, parent_operator, child_operator):
        a, b, c = self._cmp(1), self._cmp(2), self._cmp(3)
        nested = self._op(a, child_operator, b)
        assert needs_parentheses(self._op(nested, parent_operator, c), nested)
        assert needs_parentheses(self._op(c, parent_operator, nested), nested)

    def test_a_comparison_needs_none(self):
        a, b = self._cmp(1), self._cmp(2)
        assert not needs_parentheses(self._op(a, LogicalOperator.AND, b), a)

    def test_rendering_follows_the_rule(self):
        table = Table("t", [Column("id", "INT", _OWNER_T)])
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_T)
        a, b, c, d = (attr.eq(n) for n in (1, 2, 3, 4))
        and_, or_ = LogicalOperator.AND, LogicalOperator.OR

        def where(op):
            return to_sql(None, None, [attr], table, op).split(" WHERE ")[1]

        assert where(self._op(self._op(a, and_, b), and_, self._op(c, and_, d))) == \
            "t0.id = 1 AND t0.id = 2 AND t0.id = 3 AND t0.id = 4"
        assert where(self._op(self._op(a, or_, b), or_, c)) == "t0.id = 1 OR t0.id = 2 OR t0.id = 3"
        assert where(self._op(self._op(a, or_, b), and_, c)) == "(t0.id = 1 OR t0.id = 2) AND t0.id = 3"
        assert where(self._op(self._op(a, and_, b), or_, c)) == "(t0.id = 1 AND t0.id = 2) OR t0.id = 3"
