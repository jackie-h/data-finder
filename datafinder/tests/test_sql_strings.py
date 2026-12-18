"""Tests of sql_strings.py: how an operation is written as SQL text, a column reference, and a dialect."""
import datetime

import pytest

from datafinder import IntegerAttribute, sql_for_dialect, to_sql
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_milestoning_filter_operation
from datafinder.sql_strings import _column_reference, needs_parentheses, to_sql_string
from model.relational import Column, LogicalOperation, LogicalOperator, Table, Table as _OwnerTable


# --- from test_sql_strings.py
# The SQL strings: how a resolved condition or expression is written (``sql_strings``).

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


# --- from test_column_reference.py
# A column of a result is named as it was asked to be named, so a name that is not a plain identifier is quoted where it is read.

def test_a_plain_name_is_not_quoted():
    assert _column_reference("t0", "first_name") == "t0.first_name"


def test_a_name_with_a_space_is_quoted():
    assert _column_reference("t0", "First Name") == 't0."First Name"'


def test_a_quote_in_a_name_is_doubled():
    assert _column_reference("t0", 'say "hi"') == 't0."say ""hi"""'


def test_a_name_that_starts_with_a_digit_is_quoted():
    assert _column_reference("t0", "2nd") == 't0."2nd"'


# --- from test_sql_for_dialect.py
# The SQL we generate (Postgres) is written the way each dialect spells it.

class TestSqlForDialect:

    MATCH = "SELECT a FROM t WHERE a ~ 'x'"
    TRUNC = "SELECT CAST(DATE_TRUNC('month', d) AS DATE) FROM t"

    def test_the_generated_postgres_sql_is_written_as_each_backend_spells_it(self):
        assert sql_for_dialect(self.MATCH, "postgres") == self.MATCH
        assert sql_for_dialect(self.MATCH, "duckdb") == "SELECT a FROM t WHERE REGEXP_MATCHES(a, 'x')"
        assert sql_for_dialect(self.MATCH, "snowflake") == "SELECT a FROM t WHERE REGEXP_LIKE(a, 'x')"
        assert sql_for_dialect("SELECT STRING_AGG(a, ',') FROM t", "duckdb") == "SELECT LISTAGG(a, ',') FROM t"

    def test_a_date_truncation_is_written_as_the_backend_spells_it(self):
        assert sql_for_dialect(self.TRUNC, "bigquery") == "SELECT CAST(TIMESTAMP_TRUNC(d, MONTH) AS DATE) FROM t"
        assert sql_for_dialect(self.TRUNC, "postgres") == "SELECT CAST(DATE_TRUNC('MONTH', d) AS DATE) FROM t"

    def test_an_interval_is_written_as_the_backend_spells_it(self):
        assert sql_for_dialect("SELECT d + INTERVAL '7' DAY FROM t", "postgres") == "SELECT d + INTERVAL '7 DAY' FROM t"
