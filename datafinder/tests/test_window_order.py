"""rank, qcut and shift with no ``order_by`` order by the column itself. The results are in the window specs of
companies_missing_category; this tests what no spec can: the error for a direction given twice, and what ``over`` keeps."""
import pytest

from model.relational import Table, WindowFunction
from datafinder import IntegerAttribute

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


def test_a_direction_and_an_order_by_together_is_an_error():
    with pytest.raises(ValueError, match="order of its own"):
        _ID.rank(ascending=False, order_by=[_ID.ascending()])


def test_over_without_an_order_keeps_the_order_of_the_function():
    ranked = _ID.rank(ascending=False).over(partition_by=[_ID])
    assert ranked.function == WindowFunction.RANK and len(_window(ranked).order_by) == 1
    assert _window(ranked).order_by[0].direction == _ID.descending().direction
