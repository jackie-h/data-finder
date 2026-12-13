"""The type a percentile or a quantile gives. What it gives is in the finder specs (``finance_group_by_specs``), which run against the engines, and what
it refuses is in ``error_specs``; these are the behaviours that no finder query shows: the type of a column that has not been read."""

from datafinder import DecimalAttribute, DoubleAttribute, IntegerAttribute, constant
from model.relational import (
    AggregateOperator, DecimalAggregateOperation, DoubleAggregateOperation, IntegerAggregateOperation, Table)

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


