"""A value that depends on a condition, written as in polars: ``when(f.age() > 30).then("senior").otherwise("junior")``."""
import datetime
import decimal
from typing import Any, Callable

from datafinder.typed_attributes import (
    BooleanAttribute, DateAttribute, DateTimeAttribute, IntervalAttribute, StringAttribute, as_condition,
)
from model.relational import (
    type_name,
    BooleanAggregateOperation, DateAggregateOperation, DateTimeAggregateOperation, IntervalAggregateOperation, StringAggregateOperation,
    StringFunctionOperation, BooleanConstantOperation, CaseOperation, Condition, ConstantOperation, DateConstantOperation,
    DateTimeConstantOperation, DecimalConstantOperation, ExistsOperation, DoubleConstantOperation, InOperation,
    IntegerConstantOperation, IntervalConstantOperation, IsNotNullOperation, IsNullOperation, LogicalOperation, NotExistsOperation,
    NotInOperation, NotOperation, RelationalOperationElement, StringConstantOperation,
)



def _value(value) -> RelationalOperationElement:
    """A branch of the conditional: a column or expression as it is, a Python value as a constant."""
    if isinstance(value, RelationalOperationElement):
        column_with_join = getattr(value, "_column_with_join", None)
        return column_with_join() if column_with_join is not None else value
    constants: list[tuple[type, Callable[[Any], ConstantOperation]]] = [
        (bool, BooleanConstantOperation), (int, IntegerConstantOperation), (float, DoubleConstantOperation),
        (decimal.Decimal, DecimalConstantOperation), (str, StringConstantOperation),
        (datetime.datetime, DateTimeConstantOperation), (datetime.date, DateConstantOperation),
            (datetime.timedelta, IntervalConstantOperation),
    ]  # bool before int and datetime before date: each is a subclass of the next
    for python_type, constant in constants:
        if isinstance(value, python_type):
            return constant(value)
    raise TypeError(f"A branch of a conditional must be a column, an expression or a value, not a {type_name(value)}")


def _kind(value) -> str | None:
    """What a branch gives, as far as it can be told: a number, text, a boolean, a date or datetime, or an interval; ``None`` when it is not known
    (an expression whose type is not kept), which matches any other."""
    if getattr(value, "_number_kind", None) is not None:
        return "number"
    if isinstance(value, (StringConstantOperation, StringFunctionOperation, StringAggregateOperation, StringAttribute, str)):
        return "text"
    if isinstance(value, (BooleanConstantOperation, BooleanAggregateOperation, BooleanAttribute, bool)):
        return "boolean"
    if isinstance(value, (DateConstantOperation, DateTimeConstantOperation, DateAggregateOperation, DateTimeAggregateOperation, DateAttribute,
                          DateTimeAttribute, datetime.date)):
        return "date or datetime"
    if isinstance(value, (IntervalConstantOperation, IntervalAggregateOperation, IntervalAttribute, datetime.timedelta)):
        return "duration"
    if isinstance(value, (int, float, decimal.Decimal)):
        return "number"
    return None


def _same_kind(kinds: list[str | None]) -> None:
    """The branches of a conditional give one type (a number may be a whole number, a double or a decimal): a database refuses the others, each in its own words."""
    known = sorted({kind for kind in kinds if kind is not None})
    if len(known) > 1:
        raise TypeError(f"The branches of a conditional must all give the same type, but they give {' and '.join(known)}")


def _condition(condition):
    if not isinstance(condition, Condition):
        raise TypeError("A condition must be a comparison, a null check, a membership test, an exists test, a boolean column, or an and/or combination of those")
    return as_condition(condition)


def _chain(branches: list, default) -> CaseOperation:
    """The cases in order as a conditional: each later case is what the one before falls back to."""
    condition, then = branches[0]
    rest = _chain(branches[1:], default) if len(branches) > 1 else default
    return CaseOperation(condition, then, rest)


class Then(CaseOperation):
    """``when(condition).then(value)``: a column on its own (missing where the condition does not hold), or continued
    with another ``when`` or closed with ``otherwise``."""

    def __init__(self, branches: list, kinds: list | None = None):
        self._branches = branches
        self._kinds = kinds or []
        case = _chain(branches, None)
        super().__init__(case.condition, case.then, case.default)

    def when(self, condition) -> 'When':
        """Another case, tried when the ones before it do not hold."""
        return When(_condition(condition), self._branches, self._kinds)

    def otherwise(self, value) -> CaseOperation:
        """The value when none of the cases hold."""
        _same_kind([*self._kinds, _kind(value)])
        return _chain(self._branches, _value(value))


class When:
    def __init__(self, condition, earlier: list | None = None, kinds: list | None = None):
        self._condition = condition
        self._earlier = earlier or []
        self._kinds = kinds or []

    def then(self, value) -> Then:
        """The value where the condition holds. A value is a column, an expression or a Python value."""
        kinds = [*self._kinds, _kind(value)]
        _same_kind(kinds)
        return Then([*self._earlier, (self._condition, _value(value))], kinds)


def when(condition) -> When:
    """Start a conditional: ``when(f.category().eq("Technology")).then("tech").otherwise("other")``.

    Further cases follow with ``.when(...).then(...)``; with no ``otherwise`` the value is missing (NULL). A condition
    that is NULL for a row (a comparison with a missing value) is not true, so that row takes the next case."""
    return When(_condition(condition))
