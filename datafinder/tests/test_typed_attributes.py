"""Tests of typed_attributes.py: the typed attributes, what each compares with, the type that arithmetic and functions give, intervals, percentiles and vectors."""
import datetime
import decimal
from typing import assert_type

import pytest

from datafinder import (
    constant,
    DateAttribute,
    DateTimeAttribute,
    DecimalAttribute,
    DoubleAttribute,
    IntegerAttribute,
    sql_for_dialect,
    StringAttribute,
    to_sql,
)
from datafinder.pgvector_dialect import PgVector
from datafinder.runner import FinderResult
from datafinder.typed_attributes import (
    BooleanAttribute,
    DecimalAttribute,
    DoubleAttribute,
    IntervalAttribute,
    typed_attribute,
    VectorAttribute,
)
from model.relational import (
    AggregateOperator,
    DecimalAggregateOperation,
    DecimalArithmeticOperation,
    DoubleAggregateOperation,
    DoubleArithmeticOperation,
    DoubleFunctionOperation,
    IntegerAggregateOperation,
    IntegerArithmeticOperation,
    IntervalAggregateOperation,
    IntervalConstantOperation,
    IntervalOperation,
    NoOperation,
    Table,
    Table as _OwnerTable,
    UntypedArithmeticOperation,
)


# --- from test_attribute_comparison.py
# Comparing an attribute with another attribute or an expression, `ne` and `!=` on every type, and a date difference
# between two columns.

_OWNER_T = _OwnerTable('t', [])


def _table():
    table = Table("t", [("I", "INT"), ("J", "INT"), ("D", "DOUBLE"), ("E", "DOUBLE")])
    return table


def _attrs():
    return {
        "int": (IntegerAttribute("I", "I", "INT", _OWNER_T), IntegerAttribute("J", "J", "INT", _OWNER_T), 5),
        "double": (DoubleAttribute("D", "D", "DOUBLE", _OWNER_T), DoubleAttribute("E", "E", "DOUBLE", _OWNER_T), 1.5),
        "decimal": (DecimalAttribute("N", "N", "DECIMAL", _OWNER_T), DecimalAttribute("M", "M", "DECIMAL", _OWNER_T),
                    decimal.Decimal("2.5")),
        "string": (StringAttribute("S", "S", "VARCHAR", _OWNER_T), StringAttribute("T", "T", "VARCHAR", _OWNER_T), "x"),
        "date": (DateAttribute("A", "A", "DATE", _OWNER_T), DateAttribute("B", "B", "DATE", _OWNER_T), datetime.date(2024, 1, 2)),
        "datetime": (DateTimeAttribute("U", "U", "TIMESTAMP", _OWNER_T), DateTimeAttribute("V", "V", "TIMESTAMP", _OWNER_T),
                     datetime.datetime(2024, 1, 2, 3, 4, 5)),
        "boolean": (BooleanAttribute("P", "P", "BOOLEAN", _OWNER_T), BooleanAttribute("Q", "Q", "BOOLEAN", _OWNER_T), True),
    }


_ORDERED = ["int", "double", "decimal", "date", "datetime"]


def _sql(select, condition):
    return to_sql(None, None, [select], _table(), condition)


@pytest.mark.parametrize("kind", _ORDERED)
@pytest.mark.parametrize("op, symbol", [
    (lambda a, b: a < b, " < "), (lambda a, b: a <= b, " <= "), (lambda a, b: a > b, " > "),
    (lambda a, b: a >= b, " >= "), (lambda a, b: a == b, " = "), (lambda a, b: a != b, " <> "),
])
def test_an_ordered_attribute_compares_with_another_attribute(kind, op, symbol):
    left, right, _ = _attrs()[kind]
    sql = _sql(left, op(left, right))
    assert f"{left.column().name}{symbol}" in sql.replace("t0.", "")
    assert f"{symbol}t0.{right.column().name}" in sql


@pytest.mark.parametrize("kind", ["string", "boolean"])
def test_equality_of_a_string_or_boolean_attribute_with_another_attribute(kind):
    left, right, _ = _attrs()[kind]
    assert f" = t0.{right.column().name}" in _sql(left, left.eq(right))
    assert f" <> t0.{right.column().name}" in _sql(left, left.ne(right))


@pytest.mark.parametrize("kind", list(_attrs()))
def test_ne_and_not_equal_compare_with_a_value(kind):
    left, _, value = _attrs()[kind]
    assert " <> " in _sql(left, left.ne(value))
    assert " <> " in _sql(left, left != value)


def test_not_equal_is_not_the_negation_of_equal():
    # Python derives != from ==, which here is a filter and so always true: != would be False and the filter lost.
    left, _, _ = _attrs()["int"]
    condition = left != 1
    assert not isinstance(condition, bool)


def test_an_attribute_compares_with_an_expression():
    price, cost, _ = _attrs()["double"]
    sql = _sql(price, price > cost * 1.075)
    assert "t0.D > t0.E * 1.075" in sql


def test_an_expression_compares_with_an_attribute():
    price, cost, _ = _attrs()["double"]
    sql = _sql(price, price * 2 < cost)
    assert "t0.D * 2 < t0.E" in sql


def test_a_value_is_still_a_constant():
    left, _, _ = _attrs()["date"]
    assert "t0.A < '2024-01-02'" in _sql(left, left < datetime.date(2024, 1, 2))


_DATE_DIFFS = {
    "diff_days": "EXTRACT(DAY FROM (CAST(CAST(t0.B AS DATE) AS TIMESTAMP) - CAST(CAST(t0.A AS DATE) AS TIMESTAMP)))",
    "diff_months": "((EXTRACT(YEAR FROM CAST(t0.B AS DATE)) - EXTRACT(YEAR FROM CAST(t0.A AS DATE))) * 12 + "
                   "EXTRACT(MONTH FROM CAST(t0.B AS DATE)) - EXTRACT(MONTH FROM CAST(t0.A AS DATE)))",
    "diff_years": "(EXTRACT(YEAR FROM CAST(t0.B AS DATE)) - EXTRACT(YEAR FROM CAST(t0.A AS DATE)))",
}


@pytest.mark.parametrize("method", list(_DATE_DIFFS))
def test_a_date_difference_with_a_column(method):
    start, end, _ = _attrs()["date"]
    sql = _sql(getattr(start, method)(end), NoOperation())
    assert _DATE_DIFFS[method] in sql
    assert "DATE_DIFF" not in sql  # DuckDB's own function


@pytest.mark.parametrize("method, unit", [("diff_hours", "hour"), ("diff_minutes", "minute"), ("diff_seconds", "second")])
def test_a_datetime_difference_with_a_column(method, unit):
    start, end, _ = _attrs()["datetime"]
    sql = _sql(getattr(start, method)(end), NoOperation())
    seconds = {"hour": 3600, "minute": 60, "second": 1}[unit]
    assert (f"CAST(EXTRACT(EPOCH FROM (DATE_TRUNC('{unit}', CAST(t0.V AS TIMESTAMP)) - "
            f"DATE_TRUNC('{unit}', CAST(t0.U AS TIMESTAMP)))) / {seconds} AS BIGINT)") in sql


def test_a_date_difference_with_a_value_has_the_value_as_a_date():
    start, _, _ = _attrs()["date"]
    sql = _sql(start.diff_days(datetime.date(2024, 6, 15)), NoOperation())
    assert "EXTRACT(DAY FROM (CAST(CAST('2024-06-15' AS DATE) AS TIMESTAMP) - CAST(CAST(t0.A AS DATE) AS TIMESTAMP)))" in sql


def test_a_condition_is_negated_with_a_tilde():
    name = StringAttribute("N", "N", "VARCHAR", _OWNER_T)
    assert "NOT (t0.N LIKE 'MEDIUM POLISHED%')" in _sql(name, ~name.starts_with("MEDIUM POLISHED"))
    assert "NOT (t0.N LIKE 'a%' AND t0.N LIKE '%b')" in _sql(name, ~(name.starts_with("a").and_(name.ends_with("b"))))


def test_a_negated_equality_is_the_other_equality_so_a_missing_value_is_different():
    name = StringAttribute("N", "N", "VARCHAR", _OWNER_T)
    assert "WHERE t0.N <> 'x' OR t0.N IS NULL" in _sql(name, ~name.eq("x"))
    assert "WHERE t0.N = 'x'" in _sql(name, ~name.ne("x"))
    assert "t0.N <> 'x' OR t0.N IS NULL OR t0.N = 'y'" in _sql(name, ~(name.eq("x").and_(name.ne("y"))))


def test_negating_a_negation_is_the_condition_again():
    name = StringAttribute("N", "N", "VARCHAR", _OWNER_T)
    condition = name.eq("x")
    assert ~~condition is condition


def test_matches_searches_for_a_regular_expression_anywhere_in_the_text():
    name = StringAttribute("N", "N", "VARCHAR", _OWNER_T)
    assert "t0.N ~ 'Customer.*Complaints'" in _sql(name, name.matches("Customer.*Complaints"))
    assert "NOT (t0.N ~ 'a.b')" in _sql(name, ~name.matches("a.b"))


def test_matches_a_function_of_a_column():
    name = StringAttribute("N", "N", "VARCHAR", _OWNER_T)
    assert "UPPER(t0.N) ~ 'AC.*E'" in _sql(name, name.upper().matches("AC.*E"))


def test_only_a_type_with_an_order_can_be_compared_with_less_than():
    boolean = BooleanAttribute("B", "B", "BOOLEAN", _OWNER_T)
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    for column in (boolean, text):
        for compare in (lambda c: c < 1, lambda c: c <= 1, lambda c: c > 1, lambda c: c >= 1):
            with pytest.raises(TypeError):
                compare(column)
    assert IntegerAttribute("I", "I", "INT", _OWNER_T) < 1
    assert DateAttribute("D", "D", "DATE", _OWNER_T) >= datetime.date(2020, 1, 1)


def test_in_takes_the_type_of_the_column():
    table = Table("t", [("I", "INT"), ("B", "BOOLEAN"), ("S", "VARCHAR")])
    integer = IntegerAttribute("I", "I", "INT", _OWNER_T)
    assert "IN (1, 2)" in to_sql(None, None, [integer], table, integer.is_in([1, 2]))
    assert "IN ('a')" in to_sql(None, None, [integer], table, StringAttribute("S", "S", "VARCHAR", _OWNER_T).is_in(["a"]))
    assert "NOT IN (TRUE)" in to_sql(None, None, [integer], table, BooleanAttribute("B", "B", "BOOLEAN", _OWNER_T).is_not_in([True]))


def test_a_function_result_has_the_type_the_function_gives():
    from model.relational import (
        DecimalFunctionOperation, DoubleFunctionOperation, IntegerFunctionOperation, StringFunctionOperation)
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    integer = IntegerAttribute("I", "I", "INT", _OWNER_T)
    double = DoubleAttribute("D", "D", "DOUBLE", _OWNER_T)
    decimal_ = DecimalAttribute("M", "M", "DECIMAL", _OWNER_T)
    assert isinstance(text.substring(0, 2), StringFunctionOperation)
    assert isinstance(text.length(), IntegerFunctionOperation)
    # abs, ceil, floor, mod and round keep the type of what they are given
    for function in (lambda c: c.abs(), lambda c: c.ceil(), lambda c: c.floor(), lambda c: c.mod(3), lambda c: c.round()):
        assert isinstance(function(integer), IntegerFunctionOperation)
        assert isinstance(function(double), DoubleFunctionOperation)
        assert isinstance(function(decimal_), DecimalFunctionOperation)
    assert isinstance(integer.abs().abs(), IntegerFunctionOperation)
    # the square root, powers, logarithm, exponential and trigonometry give a floating-point number
    for function in (lambda c: c.sqrt(), lambda c: c.log(), lambda c: c.exp(), lambda c: c.sin(),
                     lambda c: c.atan2(1)):
        assert isinstance(function(integer), DoubleFunctionOperation)
    assert isinstance(text.length().sqrt(), DoubleFunctionOperation)
    # a whole, non-negative power of an integer is an integer; any other power is a floating-point number
    assert isinstance(integer.power(2), IntegerFunctionOperation) and integer.power(2).cast == "BIGINT"
    assert isinstance(integer ** 3, IntegerFunctionOperation)
    assert isinstance(integer.power(-1), DoubleFunctionOperation)
    assert isinstance(integer.power(0.5), DoubleFunctionOperation)  # pyright: ignore[reportArgumentType]
    assert isinstance(double.power(2), DoubleFunctionOperation) and isinstance(decimal_.power(2), DoubleFunctionOperation)
    # fill_null keeps the column's type
    assert isinstance(text.fill_null("x"), StringFunctionOperation)
    assert isinstance(integer.fill_null(0), IntegerFunctionOperation)
    assert isinstance(double.fill_null(0.0), DoubleFunctionOperation)


def test_a_text_function_is_not_ordered_and_a_number_function_is():
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    with pytest.raises(TypeError):
        _ = text.upper() < "b"  # pyright: ignore[reportOperatorIssue]
    assert text.length() < 3
    assert not hasattr(text.upper(), "sqrt") and not hasattr(text.length(), "upper")


def test_a_date_operation_is_compared_as_what_it_gives():
    from model.relational import DateArithmeticOperation, DateDiffOperation, DateExtractOperation, DateTruncOperation
    table = Table("t", [("D", "DATE"), ("T", "TIMESTAMP")])
    day = DateAttribute("D", "D", "DATE", _OWNER_T)
    moment = DateTimeAttribute("T", "T", "TIMESTAMP", _OWNER_T)
    # a part of a date and a difference are integers
    assert isinstance(day.year(), DateExtractOperation) and isinstance(moment.hour(), DateExtractOperation)
    assert isinstance(day.diff_days(datetime.date(2020, 1, 1)), DateDiffOperation)
    sql = to_sql(None, None, [day], table, day.year().is_in([2019, 2020]))
    assert "EXTRACT(YEAR FROM t0.D) IN (2019, 2020)" in sql
    assert "EXTRACT(HOUR FROM t0.T) >= 9" in to_sql(None, None, [moment], table, moment.hour() >= 9)
    assert "WHERE CAST(t0.D + INTERVAL '1' DAY AS DATE) > '2020-01-01'" in to_sql(
        None, None, [day], table, day.add_days(1) > datetime.date(2020, 1, 1))
    assert isinstance(day.first_day_of_month(), DateTruncOperation)
    assert isinstance(day.add_days(1), DateArithmeticOperation)


def test_joined_text_is_compared_for_equality_only():
    first = StringAttribute("F", "F", "VARCHAR", _OWNER_T)
    last = StringAttribute("L", "L", "VARCHAR", _OWNER_T)
    table = Table("t", [("F", "VARCHAR"), ("L", "VARCHAR")])
    name = first + " " + last
    for compare in (lambda n: n < "b", lambda n: n >= "b"):
        with pytest.raises(TypeError):
            compare(name)
    assert "IN ('Ann Lee')" in to_sql(None, None, [first], table, name.is_in(["Ann Lee"]))
    assert "NOT IN ('Ann Lee')" in to_sql(None, None, [first], table, name.is_not_in(["Ann Lee"]))
    assert "WHERE t0.F || ' ' || t0.L = 'Ann Lee'" in to_sql(None, None, [first], table, name.eq("Ann Lee"))


def test_an_aggregate_has_the_type_it_gives():
    from datafinder import when
    from model.relational import (
        BooleanAggregateOperation, DateAggregateOperation, DateTimeAggregateOperation, DecimalAggregateOperation,
        DoubleAggregateOperation, IntegerAggregateOperation, StringAggregateOperation, UntypedAggregateOperation)
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    integer = IntegerAttribute("I", "I", "INT", _OWNER_T)
    double = DoubleAttribute("D", "D", "DOUBLE", _OWNER_T)
    decimal_ = DecimalAttribute("M", "M", "DECIMAL", _OWNER_T)
    day = DateAttribute("A", "A", "DATE", _OWNER_T)
    moment = DateTimeAttribute("T", "T", "TIMESTAMP", _OWNER_T)
    # a count is an integer, whatever it counts
    for column in (text, integer, double, day):
        assert isinstance(column.count(), IntegerAggregateOperation)
        assert isinstance(column.count_distinct(), IntegerAggregateOperation)
    # the sum, minimum and maximum of a number are of its type
    for function in (lambda c: c.sum(), lambda c: c.min(), lambda c: c.max()):
        assert isinstance(function(integer), IntegerAggregateOperation)
        assert isinstance(function(double), DoubleAggregateOperation)
        assert isinstance(function(decimal_), DecimalAggregateOperation)
    # an average, standard deviation and variance are floating point, even of an integer
    for function in (lambda c: c.average(), lambda c: c.std(), lambda c: c.var(ddof=0)):
        for column in (integer, double, decimal_):
            assert isinstance(function(column), DoubleAggregateOperation)
    # the minimum and maximum of text and of dates are of their type
    assert isinstance(text.min(), StringAggregateOperation) and isinstance(text.join(","), StringAggregateOperation)
    assert isinstance(day.min(), DateAggregateOperation) and isinstance(moment.max(), DateTimeAggregateOperation)
    assert isinstance((integer > 1).all(), BooleanAggregateOperation) and isinstance((integer > 1).any(), BooleanAggregateOperation)
    # an expression of an unknown type (a case) gives an untyped sum, but a known count and average
    assert isinstance(when(integer > 1).then(1).otherwise(0).sum(), UntypedAggregateOperation)
    assert isinstance((integer * double).count(), IntegerAggregateOperation)
    assert isinstance((integer * double).average(), DoubleAggregateOperation)
    # over() keeps the type
    assert isinstance(integer.sum().over(partition_by=[text]), IntegerAggregateOperation)


def test_an_aggregate_is_ordered_only_if_what_it_gives_is():
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    integer = IntegerAttribute("I", "I", "INT", _OWNER_T)
    assert integer.sum() > 3 and integer.count() <= 2 and integer.max() + 1
    assert DateAttribute("A", "A", "DATE", _OWNER_T).max() >= datetime.date(2020, 1, 1)
    for text_aggregate in (text.min(), text.join(",")):
        with pytest.raises(TypeError):
            _ = text_aggregate < "b"  # pyright: ignore[reportOperatorIssue]
        assert text_aggregate.eq("a") and text_aggregate.starts_with("a")
    with pytest.raises(TypeError):
        _ = (integer > 1).all() < True  # pyright: ignore[reportOperatorIssue]
    assert not hasattr(text.min(), "sum")


# --- from test_arithmetic_types.py
# The type of arithmetic, as SQL types it: ``assert_type`` is checked by pyright, the ``isinstance`` by the test run.

integer = IntegerAttribute("I", "I", "INT", _OWNER_T)


other_integer = IntegerAttribute("J", "J", "INT", _OWNER_T)


double = DoubleAttribute("D", "D", "DOUBLE", _OWNER_T)


money = DecimalAttribute("M", "M", "DECIMAL", _OWNER_T)


def test_integers_stay_integers_for_add_subtract_and_multiply():
    assert isinstance(assert_type(integer + 1, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(integer - other_integer, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(2 * integer, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(1 - integer, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(integer * 2 + other_integer * 3, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(integer.abs() + 1, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(integer.sum() * 2, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(integer.count() + 1, IntegerArithmeticOperation), IntegerArithmeticOperation)


def test_a_double_makes_the_result_a_double():
    assert isinstance(assert_type(integer + 1.5, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(integer * double, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(double + 1, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(1.5 * integer, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(money * 1.5, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(integer.average() + 1, DoubleArithmeticOperation), DoubleArithmeticOperation)


def test_a_decimal_stays_a_decimal_with_an_integer_or_a_decimal():
    assert isinstance(assert_type(money + 1, DecimalArithmeticOperation), DecimalArithmeticOperation)
    assert isinstance(assert_type(integer * money, DecimalArithmeticOperation), DecimalArithmeticOperation)
    assert isinstance(assert_type(money - decimal.Decimal("1.5"), DecimalArithmeticOperation), DecimalArithmeticOperation)
    assert isinstance(assert_type(decimal.Decimal("2") * money, DecimalArithmeticOperation), DecimalArithmeticOperation)


def test_division_is_always_a_double():
    assert isinstance(assert_type(integer / 2, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(integer / other_integer, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(money / money, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(1 / integer, DoubleArithmeticOperation), DoubleArithmeticOperation)


def test_a_result_is_ordered_as_its_type_and_chains():
    table = Table("t", [("I", "INT"), ("J", "INT")])
    assert "t0.I * 2 > 4" in to_sql(None, None, [integer], table, integer * 2 > 4)
    assert "t0.I + t0.J IN (1, 2)" in to_sql(None, None, [integer], table, (integer + other_integer).is_in([1, 2]))
    # a result is not changed by chaining from it
    total = integer + 1
    _ = total * 2
    assert "t0.I + 1" in to_sql(None, None, [total], table, (total > 0))


def test_an_expression_of_unknown_kind_is_untyped_and_takes_any_comparison():
    from datafinder import when
    case = when(integer > 1).then(1).otherwise(0)
    assert isinstance(case * integer, UntypedArithmeticOperation)
    assert isinstance(case.sum() * integer, UntypedArithmeticOperation)


def test_text_is_not_arithmetic():
    text = StringAttribute("S", "S", "VARCHAR", _OWNER_T)
    with pytest.raises(TypeError):
        _ = text - 1  # pyright: ignore[reportOperatorIssue]


def test_an_aggregate_of_arithmetic_has_the_type_of_the_arithmetic():
    from model.relational import (
        DecimalAggregateOperation, DoubleAggregateOperation, IntegerAggregateOperation, UntypedAggregateOperation)
    # the sum, minimum and maximum are of the expression's kind
    assert isinstance(assert_type((integer * 2).sum(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type((integer + other_integer).max(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type((integer * double).sum(), DoubleAggregateOperation), DoubleAggregateOperation)
    assert isinstance(assert_type((integer / 2).min(), DoubleAggregateOperation), DoubleAggregateOperation)
    assert isinstance(assert_type((money * 2).sum(), DecimalAggregateOperation), DecimalAggregateOperation)
    # a count is an integer and an average is a double, whatever the kind
    assert isinstance(assert_type((money * 2).count(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type((integer * 2).average(), DoubleAggregateOperation), DoubleAggregateOperation)
    assert isinstance(assert_type((integer * 2).std(), DoubleAggregateOperation), DoubleAggregateOperation)
    # so the result can be compared and used in arithmetic as that kind
    assert isinstance(assert_type((integer * 2).sum() * 3, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type((integer * 2).sum() / (integer * 3).sum(), DoubleArithmeticOperation),
                      DoubleArithmeticOperation)
    assert (integer * 2).sum() > 10
    # a function result has aggregates of its own kind, an expression of unknown kind has untyped ones
    assert isinstance(assert_type(integer.abs().sum(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type(double.sqrt().max(), DoubleAggregateOperation), DoubleAggregateOperation)
    from datafinder import when
    assert isinstance(assert_type(when(integer > 1).then(1).otherwise(0).sum(), UntypedAggregateOperation),
                      UntypedAggregateOperation)


def test_over_keeps_the_kind_of_an_aggregate_of_arithmetic():
    from model.relational import IntegerAggregateOperation
    total = (integer * 2).sum().over(partition_by=[other_integer])
    assert isinstance(total, IntegerAggregateOperation)


def test_a_constant_has_aggregates_of_its_kind():
    import datetime
    from datafinder import constant
    from model.relational import (
        BooleanConstantOperation, DateConstantOperation, DateTimeConstantOperation, DecimalAggregateOperation,
        DecimalConstantOperation, DoubleAggregateOperation, DoubleConstantOperation, IntegerAggregateOperation,
        IntegerConstantOperation, StringConstantOperation, UntypedAggregateOperation)
    # constant() is typed by its argument
    assert isinstance(assert_type(constant(1), IntegerConstantOperation), IntegerConstantOperation)
    assert isinstance(assert_type(constant(1.5), DoubleConstantOperation), DoubleConstantOperation)
    assert isinstance(assert_type(constant(decimal.Decimal("1")), DecimalConstantOperation), DecimalConstantOperation)
    assert isinstance(assert_type(constant("x"), StringConstantOperation), StringConstantOperation)
    assert isinstance(assert_type(constant(True), BooleanConstantOperation), BooleanConstantOperation)
    assert isinstance(assert_type(constant(datetime.date(2020, 1, 1)), DateConstantOperation), DateConstantOperation)
    assert isinstance(assert_type(constant(datetime.datetime(2020, 1, 1)), DateTimeConstantOperation), DateTimeConstantOperation)
    # a number's sum, minimum and maximum are of its kind
    assert isinstance(assert_type(constant(1).sum(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type(constant(1).max(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type(constant(1.5).sum(), DoubleAggregateOperation), DoubleAggregateOperation)
    assert isinstance(assert_type(constant(decimal.Decimal("1.5")).min(), DecimalAggregateOperation), DecimalAggregateOperation)
    # a count is an integer, an average a double
    assert isinstance(assert_type(constant(1).count(), IntegerAggregateOperation), IntegerAggregateOperation)
    assert isinstance(assert_type(constant(1).average(), DoubleAggregateOperation), DoubleAggregateOperation)
    # text, dates and booleans have no typed sum
    assert isinstance(assert_type(constant("x").min(), UntypedAggregateOperation), UntypedAggregateOperation)
    assert isinstance(constant(datetime.date(2020, 1, 1)).max(), UntypedAggregateOperation)
    # a constant's kind is known to arithmetic with it, so the result is typed
    assert isinstance(constant(100.0) * integer.sum(), DoubleArithmeticOperation)
    assert isinstance(constant(2) * integer, IntegerArithmeticOperation)
    assert isinstance(integer * constant(2), IntegerArithmeticOperation)
    assert isinstance(integer * constant(2.5), DoubleArithmeticOperation)


def test_a_constant_has_arithmetic_and_comparisons_of_its_kind():
    import datetime
    from datafinder import constant
    table = Table("t", [("I", "INT"), ("D", "DOUBLE")])
    # arithmetic: the kind of the result follows the same rules as for a column
    assert isinstance(assert_type(constant(2) * 3, IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(constant(2) + constant(3), IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(10 - constant(2), IntegerArithmeticOperation), IntegerArithmeticOperation)
    assert isinstance(assert_type(constant(2) * 2.5, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(constant(1.5) * integer, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(constant(2) / 4, DoubleArithmeticOperation), DoubleArithmeticOperation)
    assert isinstance(assert_type(constant(decimal.Decimal("1.5")) + 1, DecimalArithmeticOperation), DecimalArithmeticOperation)
    assert isinstance(assert_type(integer * constant(2), IntegerArithmeticOperation), IntegerArithmeticOperation)
    # in a query
    assert "5 * t0.I" in to_sql(None, None, [constant(5) * integer], table, constant(1) < integer)
    assert "WHERE 1 < t0.I" in to_sql(None, None, [integer], table, constant(1) < integer)
    assert "WHERE 3 IN (1, 3)" in to_sql(None, None, [integer], table, constant(3).is_in([1, 3]))
    # comparisons: a number and a date are ordered, text and a boolean are only equal or not
    assert constant(1) < 2 and constant(1.5) >= 1.0 and constant(datetime.date(2020, 1, 1)) < datetime.date(2021, 1, 1)
    assert constant("a").eq("a") and constant(True).ne(False)
    for unordered in (constant("a"), constant(True)):
        with pytest.raises(TypeError):
            _ = unordered < 1  # pyright: ignore[reportOperatorIssue]
    # a text constant is not a number: it is repeated by * (as a text column is), and takes no other arithmetic
    with pytest.raises(TypeError):
        _ = constant("a") - 2  # pyright: ignore[reportOperatorIssue]
    with pytest.raises(TypeError):
        _ = constant("a") / 2  # pyright: ignore[reportOperatorIssue]
    with pytest.raises(TypeError):
        _ = constant(datetime.date(2020, 1, 1)) + 1  # pyright: ignore[reportOperatorIssue]


# --- from test_interval.py
# The time between two datetimes is an interval, a ``timedelta``: it is ordered as one, its smallest and largest are
# intervals, and a column that holds one is read as one by the step after it.

_DAY = datetime.timedelta(days=1)


def _versions() -> tuple[FinderResult, DateTimeAttribute, DateTimeAttribute]:
    table = Table("versions", [("START_TIME", "TIMESTAMP"), ("END_TIME", "TIMESTAMP"), ("QTY", "INT")])
    start = DateTimeAttribute("Start", "START_TIME", "TIMESTAMP", table)
    end = DateTimeAttribute("End", "END_TIME", "TIMESTAMP", table)
    return FinderResult(None, None, [start.alias("start"), end.alias("end")], table, NoOperation()), start, end


def test_a_datetime_minus_a_datetime_is_an_interval():
    _, start, end = _versions()
    assert isinstance(end - start, IntervalOperation)
    assert isinstance(end - datetime.datetime(2005, 1, 1), IntervalOperation)
    assert isinstance(datetime.datetime(2005, 1, 1) - end, IntervalOperation)


def test_a_datetime_minus_a_timedelta_is_still_a_datetime():
    _, start, _ = _versions()
    assert not isinstance(start - _DAY, IntervalOperation)


def test_an_interval_is_written_as_the_difference_of_the_two_times():
    result, start, end = _versions()
    table = result._table
    sql = FinderResult(None, None, [(end - start).alias("length")], table, NoOperation()).to_sql()
    assert sql == 'SELECT t0.END_TIME - t0.START_TIME AS "length" FROM versions AS t0'


def test_a_datetime_constant_in_an_interval_is_typed_as_a_timestamp():
    result, start, end = _versions()
    sql = FinderResult(None, None, [(end - datetime.datetime(2005, 1, 1)).alias("age")], result._table, NoOperation()).to_sql()
    assert "t0.END_TIME - TIMESTAMP '2005-01-01 00:00:00'" in sql


def test_an_interval_is_compared_with_a_timedelta_or_another_interval():
    result, start, end = _versions()
    sql = FinderResult(None, None, [start], result._table, (end - start) > _DAY).to_sql()
    assert "WHERE t0.END_TIME - t0.START_TIME > INTERVAL '86400' SECOND" in sql
    assert "<=" in FinderResult(None, None, [start], result._table, (end - start) <= (end - start)).to_sql()


def test_the_smallest_and_largest_interval_are_intervals():
    _, start, end = _versions()
    assert isinstance((end - start).min(), IntervalAggregateOperation)
    assert isinstance((end - start).max(), IntervalAggregateOperation)


def test_an_interval_has_no_arithmetic_or_sum():
    _, start, end = _versions()
    assert not hasattr(end - start, "sum") and not hasattr(end - start, "average")


def test_an_interval_constant_is_a_timedelta_in_seconds():
    assert isinstance(constant(_DAY), IntervalConstantOperation)
    result, start, _ = _versions()
    sql = FinderResult(None, None, [constant(datetime.timedelta(seconds=90.5)).alias("c")], result._table, NoOperation()).to_sql()
    assert "INTERVAL '90.5' SECOND" in sql


def test_a_column_of_intervals_is_read_as_one_by_the_step_after_it():
    result, start, end = _versions()
    lengths = FinderResult(None, None, [(end - start).alias("length")], result._table, NoOperation())
    assert lengths["length"].column().type == "INTERVAL"
    assert isinstance(lengths["length"], IntervalAttribute)
    assert "WHERE t0.END_TIME - t0.START_TIME > INTERVAL '86400' SECOND" in lengths.filter(lambda r: r.length > _DAY).to_sql()


def test_typed_attribute_makes_an_interval_attribute_for_an_interval_column():
    table = Table("t", [("D", "INTERVAL")])
    assert isinstance(typed_attribute("d", "INTERVAL", table), IntervalAttribute)


def test_a_case_of_intervals_takes_the_longer_and_is_typed_as_an_interval():
    from datafinder.conditional import when
    result, start, end = _versions()
    gap = end - start
    longer = when(gap > _DAY).then(gap).otherwise(_DAY)
    step = FinderResult(None, None, [longer.alias("longer")], result._table, NoOperation())
    assert step["longer"].column().type == "INTERVAL"


def test_an_interval_column_comes_back_as_timedeltas():
    import pyarrow as pa
    from datafinder.output import arrow_table_to_numpy, arrow_table_to_pandas
    interval = pa.MonthDayNano
    table = pa.table({"d": pa.array([pa.scalar((0, 2, 5_000_000_000), pa.month_day_nano_interval()).as_py(), None],
                                    pa.month_day_nano_interval())})
    assert interval  # the values are (months, days, nanoseconds)
    assert arrow_table_to_numpy(table)[0, 0] == datetime.timedelta(days=2, seconds=5)
    assert arrow_table_to_pandas(table)["d"][0] == datetime.timedelta(days=2, seconds=5)


def test_an_interval_of_months_has_no_fixed_length_and_is_refused():
    import pyarrow as pa
    from datafinder.output import arrow_table_to_numpy
    table = pa.table({"d": pa.array([(1, 0, 0)], pa.month_day_nano_interval())})
    with pytest.raises(ValueError, match="months"):
        arrow_table_to_numpy(table)


# --- from test_percentile.py
# The type a percentile or a quantile gives. What it gives is in the finder specs (``finance_group_by_specs``), which run against the engines, and what
# it refuses is in ``error_specs``; these are the behaviours that no finder query shows: the type of a column that has not been read.

_T = Table("t", [("PRICE", "DOUBLE"), ("QTY", "INT"), ("G", "INT")])


_PRICE = DoubleAttribute("Price", "PRICE", "DOUBLE", _T)


_QTY = IntegerAttribute("Qty", "QTY", "INT", _T)


_G = IntegerAttribute("G", "G", "INT", _T)


def test_a_continuous_percentile_is_a_double_of_the_fraction_of_the_group():
    percentile = _QTY.percentile(0.95)
    assert isinstance(percentile, DoubleAggregateOperation)
    assert percentile.operator == AggregateOperator.PERCENTILE_CONT and percentile.fraction == 0.95 and not percentile.from_largest


def test_a_discrete_percentile_is_of_the_type_of_the_attribute():
    percentile = _QTY.percentile(0.5, continuous=False)
    assert isinstance(percentile, IntegerAggregateOperation) and percentile.operator == AggregateOperator.PERCENTILE_DISC
    assert isinstance(_PRICE.percentile(0.5, continuous=False), DoubleAggregateOperation)
    amount = DecimalAttribute("Amount", "AMOUNT", "DECIMAL(10, 2)", Table("a", [("AMOUNT", "DECIMAL(10, 2)")]))
    assert isinstance(amount.percentile(0.5, continuous=False), DecimalAggregateOperation)
    assert isinstance(constant(5).percentile(0.5, continuous=False), IntegerAggregateOperation)


def test_a_percentile_read_from_the_largest_value_says_so():
    assert _QTY.percentile(0.25, ascending=False).from_largest


def test_the_fractions_0_and_1_are_allowed():
    assert _QTY.percentile(0).fraction == 0.0 and _QTY.percentile(1).fraction == 1.0


def test_a_quantile_is_a_double_unless_it_is_a_value_that_is_there():
    assert isinstance(_QTY.quantile(0.5), DoubleAggregateOperation)
    assert isinstance(_QTY.quantile(0.5, method="inverted_cdf"), IntegerAggregateOperation)
    assert _QTY.quantile(0.9, method="inverted_cdf").operator == AggregateOperator.PERCENTILE_DISC


# --- from test_vector_attribute.py
# What a vector query does that no finder spec shows: the errors it raises, the column type it is made from, and the SQL written for Postgres, the
# engine with no live runner here (pgvector). The distances themselves, and the nearest rows, are specced in companies_specs (``cosine_distance_of_each_company``
# and the ``nearest_*`` specs), which DuckDB and Spark run.

_OWNER = Table("companies", [])


def _embedding(db_type: str = "VECTOR(3)") -> VectorAttribute:
    return VectorAttribute("Embedding", "embedding", db_type, _OWNER)


def test_a_vector_column_is_a_vector_attribute_with_its_dimension():
    attribute = typed_attribute("embedding", "VECTOR(1536)", _OWNER)
    assert isinstance(attribute, VectorAttribute) and attribute.dimension() == 1536


def test_the_dimension_is_unknown_when_the_type_does_not_say():
    assert _embedding("VECTOR").dimension() is None


@pytest.mark.parametrize("distance", ["cosine_distance", "l2_distance", "inner_product"])
def test_a_distance_is_a_floating_point_number_of_the_query(distance):
    """So it can be rounded, compared, ordered by and aggregated as any number is."""
    assert isinstance(getattr(_embedding(), distance)([1, 0, 0]), DoubleFunctionOperation)


def test_a_vector_of_a_column_of_unknown_length_is_not_checked():
    assert _embedding("VECTOR").cosine_distance([1, 2]) is not None


def test_the_generated_sql_is_pgvectors_and_postgres_writes_it_as_it_is():
    """The SQL we generate is Postgres with pgvector: ``COSINE_DISTANCE``, ``L2_DISTANCE`` and ``INNER_PRODUCT`` of the column and a ``VECTOR(n)``."""
    query = to_sql(None, None, [_embedding().cosine_distance([1, 0.5, 0]), _embedding().l2_distance([1, 0.5, 0]), _embedding().inner_product([1, 0.5, 0])],
                   _OWNER, NoOperation(), None, None, None)
    vector = "CAST(ARRAY[1.0, 0.5, 0.0] AS VECTOR(3))"
    assert f"COSINE_DISTANCE(t0.embedding, {vector})" in query and f"L2_DISTANCE(t0.embedding, {vector})" in query \
        and f"INNER_PRODUCT(t0.embedding, {vector})" in query
    postgres = sql_for_dialect(query, PgVector)
    assert f"L2_DISTANCE(t0.embedding, {vector})" in postgres and f"INNER_PRODUCT(t0.embedding, {vector})" in postgres
    assert "EUCLIDEAN_DISTANCE" not in postgres and "DOT_PRODUCT" not in postgres  # not sqlglot's own names for them
