from __future__ import annotations

import datetime
import decimal
import math
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Callable, Generic, Iterable, Iterator, Sequence, TypeVar, overload

from model.iso_dates import parse_date, parse_datetime

if TYPE_CHECKING:
    from model.milestoning import AsOf, MilestoningColumns


T = TypeVar("T")
K = TypeVar("K")  # the kind of number an expression holds: int, float or Decimal
AG = TypeVar("AG", bound="AggregateOperation")  # the aggregate that gives an expression's own type


# Interface
class RelationalOperationElement:
    def __init__(self):
        pass

    def _arithmetic_operand(self) -> 'RelationalOperationElement':
        """This expression as an operand of arithmetic; an attribute reads its column."""
        return self


def _element(mixed_in: object) -> 'RelationalOperationElement':
    """The expression a mixin (Sortable, Aliasable) is part of: they are only mixed into relational elements."""
    assert isinstance(mixed_in, RelationalOperationElement), f"{type(mixed_in).__name__} is not a relational element"
    return mixed_in


class _Operand:
    """What the mixins that follow (aggregates, comparisons, arithmetic, text and date functions) need of the expression they are part of:
    it gives an operand, and says its kind of number (``_number_kind``, from the bundle of the kind: ``IntegerValue`` and the others) and, for a type that
    is not a number, its own aggregate (``_value_aggregate``, set on the class once the aggregates are defined, or the one that its bundle has in
    ``KIND_AGGREGATES``). A number's function result and aggregate are in ``NUMBER_KINDS``."""
    if TYPE_CHECKING:
        _number_kind: 'type | None'
        _value_aggregate: 'type[AggregateOperation]'

        def _arithmetic_operand(self) -> 'RelationalOperationElement': ...

    def _aggregate_label(self, prefix: str) -> str:
        """The name of an aggregate of this expression: ``Sum Expression``. A column names it for itself (``Sum Price``)."""
        return prefix + ' Expression'


def _nulls_first(direction: 'SortDirection', nulls: str | None) -> bool:
    """Whether a missing value comes first. By default a missing value is the smallest value, as in Legend's databases: first when
    sorting ascending and last when sorting descending. ``nulls`` is ``"first"`` or ``"last"`` to say otherwise."""
    if nulls is None:
        return direction == SortDirection.ASC
    if nulls not in ('first', 'last'):
        raise ValueError(f"nulls is 'first' or 'last', not {nulls!r}")
    return nulls == 'first'


class Sortable:
    """Something the result can be ordered by: ``f.id_().count().ascending()``.

    A missing value is the smallest value unless ``nulls`` says where it goes: ``f.category().ascending(nulls="last")``."""

    def ascending(self, nulls: str | None = None) -> 'SortOperation':
        """Sort by this expression, smallest first. A missing value is first, unless ``nulls`` is ``"last"``."""
        return SortOperation(_element(self), SortDirection.ASC, _nulls_first(SortDirection.ASC, nulls))

    def descending(self, nulls: str | None = None) -> 'SortOperation':
        """Sort by this expression, largest first. A missing value is last, unless ``nulls`` is ``"first"``."""
        return SortOperation(_element(self), SortDirection.DESC, _nulls_first(SortDirection.DESC, nulls))


class Aliasable:
    """Something that can be a column of the result, so can be given a name there: ``f.price().sum().alias("Total")``.
    As in Pure, the name is held by an ``Alias`` that wraps the column."""

    def alias(self, name: str, description: str | None = None) -> 'Alias':
        """The column under ``name``. ``description`` says what it holds: it is the COMMENT of the column in a view that has comments."""
        return Alias(_element(self), name, description)


@dataclass(frozen=True)
class NumberKind:
    """What an expression holding a number of one kind (``int``, ``float`` or ``decimal.Decimal``) gives: the function result that is of its own kind
    (``abs`` of an integer is an integer), and the aggregate (the sum, minimum and maximum of an integer are integers). It is set once, in
    ``NUMBER_KINDS``, below the classes that it names, which are defined after the mixins that use it."""
    function: 'Callable[..., Any]'  # the function result: ``IntegerFunctionOperation(input, function, label, second_arg=...)``
    aggregate: 'type[AggregateOperation]'


NUMBER_KINDS: 'dict[type, NumberKind]' = {}

# the aggregate of a bundle that is not a number (``IntervalKind``), set below the aggregate classes, as NUMBER_KINDS is
KIND_AGGREGATES: 'dict[type, type[AggregateOperation]]' = {}


def value_aggregate_of(expression: object) -> 'type[AggregateOperation] | None':
    """The aggregate that gives an expression's own type, the type of its sum, minimum and maximum: by its kind of number, else as its class says
    (``_value_aggregate``), else None, which gives the untyped aggregate."""
    explicit = getattr(expression, '_value_aggregate', None)
    if explicit is not None:
        return explicit
    number = getattr(expression, '_number_kind', None)
    if number is not None:
        return NUMBER_KINDS[number].aggregate
    return next((KIND_AGGREGATES[base] for base in type(expression).__mro__ if base in KIND_AGGREGATES), None)


def number_function_of(expression: object) -> 'Callable[..., Any]':
    """The function result that is of an expression's own kind of number: what ``abs`` of an integer, and ``fill_null`` of one, give."""
    return NUMBER_KINDS[getattr(expression, '_number_kind')].function


class Aggregates(_Operand, Generic[AG]):
    """Aggregates of an expression, as a column has them: ``(f.price() * f.quantity()).sum()``, ``constant(1).sum()``,
    ``when(...).then(5.0).otherwise(1.0).sum()``.

    ``AG`` is the aggregate that gives the expression's own type, the type of its ``sum``, ``min`` and ``max``: an
    integer expression has an IntegerAggregateOperation sum. An expression whose type is not known has an
    UntypedAggregateOperation. A count is an integer, and an average, standard deviation and variance are floating
    point, whatever the type."""

    def _aggregate(self, operator: 'AggregateOperator', label: str, kind: 'type[AggregateOperation] | None' = None) -> Any:
        """The aggregate of ``kind``, else of the expression's own type: what the method that asks for it says it gives."""
        value_kind: 'type[AggregateOperation] | None' = kind or value_aggregate_of(self)
        return (value_kind or UntypedAggregateOperation)(self._arithmetic_operand(), operator, self._aggregate_label(label))

    def sum(self) -> AG:
        return self._aggregate(AggregateOperator.SUM, 'Sum')

    def min(self) -> AG:
        return self._aggregate(AggregateOperator.MIN, 'Min')

    def max(self) -> AG:
        return self._aggregate(AggregateOperator.MAX, 'Max')

    def average(self) -> 'DoubleAggregateOperation':
        return self._aggregate(AggregateOperator.AVERAGE, 'Average', DoubleAggregateOperation)

    def count(self) -> 'IntegerAggregateOperation':
        return self._aggregate(AggregateOperator.COUNT, 'Count', IntegerAggregateOperation)

    def std(self, ddof: int = 1) -> 'DoubleAggregateOperation':
        return self._aggregate(AggregateOperator.STDDEV_SAMP if _sample(ddof) else AggregateOperator.STDDEV_POP, 'Std',
                               DoubleAggregateOperation)

    def var(self, ddof: int = 1) -> 'DoubleAggregateOperation':
        return self._aggregate(AggregateOperator.VAR_SAMP if _sample(ddof) else AggregateOperator.VAR_POP, 'Var',
                               DoubleAggregateOperation)

    def quantile(self, p: float, method: str = "linear") -> 'AG | DoubleAggregateOperation':
        """``percentile`` as numpy and pandas name it, with ``method`` as numpy does: ``"linear"`` (the default) interpolates between the
        two values either side of ``p``, as ``percentile(p)`` does, and ``"inverted_cdf"`` is the nearest value that is there, as
        ``percentile(p, continuous=False)`` is. ``quantile(0.5)`` is the median."""
        return _quantile_operation(self._arithmetic_operand(), p, method, self._aggregate_label('Quantile'), value_aggregate_of(self))

    def percentile(self, p: float, ascending: bool = True, continuous: bool = True) -> 'AG | DoubleAggregateOperation':
        """The value that the fraction ``p`` (between 0 and 1) of the group falls below: ``percentile(0.5)`` is the median. It interpolates
        between the neighbouring values, unless ``continuous=False``, which gives the nearest value that is there and is of the type of the
        expression. ``ascending=False`` reads the group from the largest value, so ``percentile(0.95, ascending=False)`` is the 5th."""
        return _percentile_operation(self._arithmetic_operand(), p, ascending, continuous, self._aggregate_label('Percentile'),
                                     value_aggregate_of(self))


class Extremes(_Operand, Generic[AG]):
    """The smallest and largest of a group, for an expression that can be ordered but not summed. They are of the
    expression's own type: the minimum of an interval is an interval."""

    def _extreme(self, operator: 'AggregateOperator', label: str) -> Any:
        aggregate = value_aggregate_of(self)
        assert aggregate is not None, f"{type(self).__name__} has no aggregate of its own type"
        return aggregate(self._arithmetic_operand(), operator, self._aggregate_label(label))

    def min(self) -> AG:
        return self._extreme(AggregateOperator.MIN, 'Min')

    def max(self) -> AG:
        return self._extreme(AggregateOperator.MAX, 'Max')


def type_name(value) -> str:
    """The type of a value in words that do not depend on a programming language, for a message."""
    if value is None:
        return "nothing"
    for kind, name in [(bool, "boolean"), (int, "whole number"), (float, "decimal number"), (decimal.Decimal, "decimal number"), (str, "text"),
                       (datetime.datetime, "date and time"), (datetime.date, "date"), (datetime.timedelta, "duration"), ((list, tuple), "list")]:
        if isinstance(value, kind):
            return name
    return "value of another type"


def quoted(names) -> str:
    """Names for a message: ``"a", "b"``."""
    return ", ".join(f'"{name}"' for name in names)


def _percentile_operation(element: RelationalOperationElement, p: float, ascending: bool, continuous: bool, label: str,
                          discrete_kind: 'Callable[..., AggregateOperation] | None') -> Any:
    """A percentile of ``element``: ``p`` is a fraction between 0 and 1 (0.5 is the median, 0.95 the 95th percentile). A continuous
    percentile interpolates between the two values either side of the position, so it is floating point; a discrete one is the nearest
    value that is there, so it is of the type of ``element``."""
    if isinstance(p, bool) or not isinstance(p, (int, float)) or not 0 <= p <= 1:
        raise ValueError(f"A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but {p if isinstance(p, (int, float)) and not isinstance(p, bool) else 'a value of type ' + type_name(p)} was given")
    if continuous:
        return DoubleAggregateOperation(element, AggregateOperator.PERCENTILE_CONT, label, fraction=float(p), from_largest=not ascending)
    return (discrete_kind or UntypedAggregateOperation)(element, AggregateOperator.PERCENTILE_DISC, label, fraction=float(p), from_largest=not ascending)


_QUANTILE_METHODS = {"linear": True, "inverted_cdf": False}


def _quantile_operation(element: RelationalOperationElement, p: float, method: str, label: str,
                        discrete_kind: 'Callable[..., AggregateOperation] | None') -> Any:
    """A quantile of ``element``, as numpy names them: ``method="linear"`` interpolates between the two values either side of the position
    (a continuous percentile) and ``"inverted_cdf"`` is the smallest value that at least the fraction ``p`` of the group is at or below
    (a discrete percentile). The other methods of numpy and pandas (``lower``, ``higher``, ``nearest``, ``midpoint``, ...) are not in SQL."""
    if method not in _QUANTILE_METHODS:
        raise ValueError(f'A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), '
                         f'but "{method}" was given: other methods cannot be written in SQL')
    return _percentile_operation(element, p, True, _QUANTILE_METHODS[method], label, discrete_kind)


def _sample(ddof: int) -> bool:
    if ddof not in (0, 1):
        raise ValueError(f"The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but {ddof} was given")
    return ddof == 1


class Membership(_Operand, Generic[T]):
    """A value tested against a list of values of its type, ``IN (...)``: ``f.name().substring(0, 4).is_in(["beta", "Hell"])``. It is on the
    expressions and columns that Equatable is on, and on a computed boolean (a comparison, ``&`` or ``|``: ``r.big.is_in([True, False])``),
    which must not take ``==`` as Equatable does, as conditions are compared and kept in sets as objects."""

    def _to_constant(self, value: T) -> 'ConstantOperation':
        """A Python value as the constant this compares with. A column narrows it to its type."""
        return _value_operand(value)

    def _from_text(self, text: str) -> Any:
        """A value written as text, as the value this column holds: the text as it is, unless the column reads it (a date or a datetime)."""
        return text

    def _constants(self, values: 'Iterable[T]') -> 'list[ConstantOperation]':
        read: list[Any] = [self._from_text(v) if isinstance(v, str) else v for v in values]
        values = read
        if not values:
            raise ValueError("A list of values to test against must have at least one value")
        mine = value_kind(self)
        for v in values:
            theirs = value_kind(v)
            if mine is not None and theirs is not None and mine != theirs:
                raise TypeError(f"A list of values to test against must be of the type tested, but the value is {mine} and one in the list is {theirs}")
        if any(v is None for v in values):
            raise TypeError("A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: "
                            "test for a missing value with a null check instead")
        constants = [self._to_constant(v) for v in values]
        return constants

    def is_in(self, values: 'Iterable[T]') -> 'InOperation':
        """The expression is one of ``values``: ``f.name().substring(0, 4).is_in(["beta", "Hell"])``."""
        return InOperation(self._arithmetic_operand(), self._constants(values))

    def is_not_in(self, values: 'Iterable[T]') -> 'NotInOperation':
        """The expression is none of ``values``."""
        return NotInOperation(self._arithmetic_operand(), self._constants(values))


class Equatable(Membership[T]):
    """Equality for an expression or a column whose values are ``T``: ``eq``, ``ne``, ``==`` and ``!=``, and the ``is_in`` and ``is_not_in`` of
    Membership. The other side is a ``T``, another column or an expression, and each gives a filter.

    ``==`` and ``!=`` build a comparison, as on every column. A type that has an order takes Orderable instead.
    A boolean or a string is Equatable only."""

    def _compared(self, operator: 'ComparisonOperator', other) -> 'ComparisonOperation':
        if isinstance(other, str):
            other = self._from_text(other)
        mine, theirs = value_kind(self), value_kind(other)
        if mine is not None and theirs is not None and mine != theirs:
            raise TypeError(f"A comparison needs the same type on each side, but one side is {mine} and the other is {theirs}")
        right = other._arithmetic_operand() if isinstance(other, RelationalOperationElement) else self._to_constant(other)
        return ComparisonOperation(self._arithmetic_operand(), operator, right)

    def eq(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        """The expression equals a value, or another column or expression."""
        return self._compared(ComparisonOperator.EQUAL, other)

    def ne(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        """The expression does not equal a value, or another column or expression."""
        return self._compared(ComparisonOperator.NOT_EQUAL, other)

    def __eq__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':  # pyright: ignore[reportIncompatibleMethodOverride]
        return self.eq(other)

    def __ne__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':  # pyright: ignore[reportIncompatibleMethodOverride]
        return self.ne(other)

    __hash__ = object.__hash__  # defining __eq__ would otherwise make an expression unhashable


class Orderable(Equatable[T]):
    """Equatable, and ordered: ``<``, ``<=``, ``>`` and ``>=`` against a ``T``, another column or an expression."""

    def __lt__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        return self._compared(ComparisonOperator.LESS_THAN, other)

    def __le__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        return self._compared(ComparisonOperator.LESS_THAN_OR_EQUAL_TO, other)

    def __gt__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        return self._compared(ComparisonOperator.GREATER_THAN, other)

    def __ge__(self, other: 'T | RelationalOperationElement') -> 'ComparisonOperation':
        return self._compared(ComparisonOperator.GREATER_THAN_OR_EQUAL_TO, other)


class Comparable(Orderable[Any]):
    """Comparisons for an expression whose type is not known: ``f.price() * 2 > 10``, ``f.first() + f.last() == "AnnLee"``.
    The other side is any value, another column or an expression. An expression whose type is known takes Equatable or
    Orderable with that type instead."""


class ArithmeticOperator(Enum):
    ADD = '+'
    SUBTRACT = '-'
    MULTIPLY = '*'
    DIVIDE = '/'


def value_kind(value) -> 'str | None':
    """What a value or an expression is, for a message and for a check that two sides of a comparison are of one type: ``number``, ``text``,
    ``boolean``, ``date or datetime`` or ``duration``, or None when it is not known (which matches any other)."""
    explicit = getattr(value, '_value_kind', None)
    if explicit is not None:
        return explicit
    if isinstance(value, (bool, BooleanConstantOperation)):
        return 'boolean'
    if _number_kind_of(value) is not None:
        return 'number'
    if isinstance(value, (str, StringConstantOperation, ConcatOperation)):
        return 'text'
    if isinstance(value, (datetime.date, DateConstantOperation, DateTimeConstantOperation)):
        return 'date or datetime'
    if isinstance(value, (datetime.timedelta, IntervalConstantOperation)):
        return 'duration'
    return None


def _constant_operand(value) -> 'ConstantOperation':
    if isinstance(value, bool) or not isinstance(value, (int, float, decimal.Decimal)):
        raise TypeError(f"Arithmetic needs a number on each side, but one side is of type {type_name(value)}")
    if isinstance(value, int):
        return IntegerConstantOperation(value)
    if isinstance(value, float):
        return DoubleConstantOperation(value)
    return DecimalConstantOperation(value)


def _number_kind_of(value) -> 'type | None':
    """The kind of number a value or an expression is: ``int``, ``float`` or ``decimal.Decimal``, or None if not known."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float, decimal.Decimal)):
        return type(value)
    return getattr(value, '_number_kind', None)


def _arithmetic_result_kind(operator: 'ArithmeticOperator', a: 'type | None', b: 'type | None') -> 'type | None':
    """The kind of number ``a operator b`` gives, as SQL gives it: ``/`` is always a double; otherwise a double if either
    is, else a decimal if either is, else an integer. None if either side is not known."""
    if a is None or b is None:
        return None
    if operator is ArithmeticOperator.DIVIDE or float in (a, b):
        return float
    if decimal.Decimal in (a, b):
        return decimal.Decimal
    return int


class Arithmetic(_Operand, Generic[K]):
    """The operators ``+ - * /`` for an expression that holds a number of kind ``K`` (``int``, ``float`` or
    ``decimal.Decimal``): ``a + b``, ``a * 2``, ``1 - a``. The other operand is a number or another numeric expression.

    The result is typed as SQL types it: ``+ - *`` of two integers is an integer, of an integer and a decimal a
    decimal, with a double a double; ``/`` is always a double. An expression whose kind is not known gives an
    UntypedArithmeticOperation, which takes any comparison."""

    def _numeric(self) -> None:
        """Raise if this expression is not a number."""

    def _arithmetic(self, operator: 'ArithmeticOperator', other, reflected: bool) -> 'ArithmeticOperation':
        self._numeric()
        if isinstance(other, RelationalOperationElement):
            if isinstance(other, Arithmetic):
                other._numeric()
            operand = other._arithmetic_operand()
        else:
            operand = _constant_operand(other)
        me = self._arithmetic_operand()
        left, right = (operand, me) if reflected else (me, operand)
        mine, theirs = getattr(self, '_number_kind', None), _number_kind_of(other)
        result = _ARITHMETIC_RESULTS[_arithmetic_result_kind(operator, mine, theirs)](left, operator, right)
        result.integer_operands = mine is int and theirs is int
        return result

    @overload
    def __add__(self: 'Arithmetic[int]', other: 'int | Arithmetic[int]') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __add__(self: 'Arithmetic[int]', other: 'decimal.Decimal | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __add__(self: 'Arithmetic[int]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __add__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __add__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal | Arithmetic[int] | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __add__(self: 'Arithmetic[decimal.Decimal]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __add__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __add__(self, other):
        return self._arithmetic(ArithmeticOperator.ADD, other, False)

    @overload
    def __radd__(self: 'Arithmetic[int]', other: 'int') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __radd__(self: 'Arithmetic[int]', other: 'decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __radd__(self: 'Arithmetic[int]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __radd__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __radd__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __radd__(self: 'Arithmetic[decimal.Decimal]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __radd__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __radd__(self, other):
        return self._arithmetic(ArithmeticOperator.ADD, other, True)

    @overload
    def __sub__(self: 'Arithmetic[int]', other: 'int | Arithmetic[int]') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __sub__(self: 'Arithmetic[int]', other: 'decimal.Decimal | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __sub__(self: 'Arithmetic[int]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __sub__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __sub__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal | Arithmetic[int] | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __sub__(self: 'Arithmetic[decimal.Decimal]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __sub__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __sub__(self, other):
        return self._arithmetic(ArithmeticOperator.SUBTRACT, other, False)

    @overload
    def __rsub__(self: 'Arithmetic[int]', other: 'int') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __rsub__(self: 'Arithmetic[int]', other: 'decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __rsub__(self: 'Arithmetic[int]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rsub__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rsub__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __rsub__(self: 'Arithmetic[decimal.Decimal]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rsub__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __rsub__(self, other):
        return self._arithmetic(ArithmeticOperator.SUBTRACT, other, True)

    @overload
    def __mul__(self: 'Arithmetic[int]', other: 'int | Arithmetic[int]') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __mul__(self: 'Arithmetic[int]', other: 'decimal.Decimal | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __mul__(self: 'Arithmetic[int]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __mul__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __mul__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal | Arithmetic[int] | Arithmetic[decimal.Decimal]') -> 'DecimalArithmeticOperation': ...

    @overload
    def __mul__(self: 'Arithmetic[decimal.Decimal]', other: 'float | Arithmetic[float]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __mul__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __mul__(self, other):
        return self._arithmetic(ArithmeticOperator.MULTIPLY, other, False)

    @overload
    def __rmul__(self: 'Arithmetic[int]', other: 'int') -> 'IntegerArithmeticOperation': ...  # pyright: ignore[reportOverlappingOverload]

    @overload
    def __rmul__(self: 'Arithmetic[int]', other: 'decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __rmul__(self: 'Arithmetic[int]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rmul__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rmul__(self: 'Arithmetic[decimal.Decimal]', other: 'int | decimal.Decimal') -> 'DecimalArithmeticOperation': ...

    @overload
    def __rmul__(self: 'Arithmetic[decimal.Decimal]', other: 'float') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rmul__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __rmul__(self, other):
        return self._arithmetic(ArithmeticOperator.MULTIPLY, other, True)

    @overload
    def __truediv__(self: 'Arithmetic[int]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __truediv__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __truediv__(self: 'Arithmetic[decimal.Decimal]', other: 'int | float | decimal.Decimal | Arithmetic[int] | Arithmetic[float] | Arithmetic[decimal.Decimal]') -> 'DoubleArithmeticOperation': ...

    @overload
    def __truediv__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __truediv__(self, other):
        return self._arithmetic(ArithmeticOperator.DIVIDE, other, False)

    @overload
    def __rtruediv__(self: 'Arithmetic[int]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rtruediv__(self: 'Arithmetic[float]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rtruediv__(self: 'Arithmetic[decimal.Decimal]', other: 'int | float | decimal.Decimal') -> 'DoubleArithmeticOperation': ...

    @overload
    def __rtruediv__(self, other: 'RelationalOperationElement') -> 'UntypedArithmeticOperation': ...

    def __rtruediv__(self, other):
        return self._arithmetic(ArithmeticOperator.DIVIDE, other, True)


class Operation(RelationalOperationElement, Aliasable):
    def __init__(self):
        super().__init__()


class BooleanAggregates:
    """The aggregates of a boolean: ``(f.quantity() > 20).all()`` is true for a group where every row holds, ``.any()`` where at least one
    does (``BOOL_AND`` and ``BOOL_OR``). They collapse the rows of a group to one boolean, as ``sum`` does for numbers.

    A row where the condition is unknown (a missing value) is left out, as SQL's aggregates leave it out. A group with no row left, whether it has no rows or
    only unknown ones, is the identity: ``all()`` is true and ``any()`` is false, as Python's ``all([])`` and ``any([])`` are."""

    def all(self) -> 'BooleanAggregateOperation':
        return BooleanAggregateOperation(_element(self), AggregateOperator.BOOL_AND, 'All Expression')

    def any(self) -> 'BooleanAggregateOperation':
        return BooleanAggregateOperation(_element(self), AggregateOperator.BOOL_OR, 'Any Expression')


class Condition(BooleanAggregates, RelationalOperationElement, Aliasable):
    """An expression whose value is true, false or unknown: a comparison, a test for null, an IN, an EXISTS, ``&``, ``|`` and ``~`` of those,
    and a boolean column. It is what a filter, a HAVING, a join condition and a ``when`` need, and it is also a value, which can be shown as a
    column.

    It is closed under boolean logic, which is what makes it one: ``&`` and ``|`` (``and_`` and ``or_``) combine two, and ``~`` negates one
    (``~f.name().starts_with("Acme")``, as in pandas, polars and SQLAlchemy, since Python's ``and``, ``or`` and ``not`` cannot be overloaded).
    Bracket each side of ``&`` and ``|``, as they bind more tightly than ``==``: ``(a == b) & (c != d)``.

    It is not an ``Operation``, which is a node with operands: a boolean column is a condition and a leaf. A comparison is both."""

    def and_(self, other: 'Condition') -> 'LogicalOperation':
        return LogicalOperation(self, LogicalOperator.AND, other)

    def or_(self, other: 'Condition') -> 'LogicalOperation':
        return LogicalOperation(self, LogicalOperator.OR, other)

    def __and__(self, other: 'Condition') -> 'LogicalOperation':
        return self.and_(other)

    def __or__(self, other: 'Condition') -> 'LogicalOperation':
        return self.or_(other)

    def __invert__(self) -> 'NotOperation':
        return NotOperation(self)


class NoOperation(Operation, Condition):
    def __init__(self):
        super().__init__()

N = TypeVar("N", bound="ScalarFunctionOperation")


def _diff_other(other):
    """The other side of a date difference: a value stays as it is, a column or expression becomes its operand."""
    return other._arithmetic_operand() if isinstance(other, RelationalOperationElement) else other


class StringFunctions:
    """Functions of text. The user of this class provides ``_function_input()`` and ``_function_label()``."""

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...

    def upper(self):
        """Return the value converted to uppercase. Equivalent to ``str.upper()``."""
        return string_function(self._function_input(), ScalarFunction.UPPER, 'Upper ' + self._function_label())

    def lower(self):
        """Return the value converted to lowercase. Equivalent to ``str.lower()``."""
        return string_function(self._function_input(), ScalarFunction.LOWER, 'Lower ' + self._function_label())

    def strip(self):
        """Remove leading and trailing spaces, as SQL's trim does. A tab is not removed, where ``str.strip()`` removes it (and whether a no-break space
        is removed depends on the database)."""
        return string_function(self._function_input(), ScalarFunction.TRIM, 'Strip ' + self._function_label())

    def lstrip(self):
        """Remove leading spaces, as SQL's trim does. A tab is not removed, where ``str.lstrip()`` removes it (and whether a no-break space
        is removed depends on the database)."""
        return string_function(self._function_input(), ScalarFunction.LTRIM, 'Lstrip ' + self._function_label())

    def rstrip(self):
        """Remove trailing spaces, as SQL's trim does. A tab is not removed, where ``str.rstrip()`` removes it (and whether a no-break space
        is removed depends on the database)."""
        return string_function(self._function_input(), ScalarFunction.RTRIM, 'Rstrip ' + self._function_label())

    def length(self):
        """Return the number of characters. Equivalent to ``len(s)``."""
        return integer_function(self._function_input(), ScalarFunction.LENGTH, 'Length ' + self._function_label())

    def reverse(self):
        """Return the value with characters in reverse order. Equivalent to ``s[::-1]``."""
        return string_function(self._function_input(), ScalarFunction.REVERSE, 'Reverse ' + self._function_label())

    def left(self, n: int):
        """Return the first ``n`` characters. Equivalent to ``s[:n]``."""
        return string_function(self._function_input(), ScalarFunction.LEFT, 'Left ' + self._function_label(), extra_args=[n])

    def right(self, n: int):
        """Return the last ``n`` characters. Equivalent to ``s[-n:]``."""
        return string_function(self._function_input(), ScalarFunction.RIGHT, 'Right ' + self._function_label(), extra_args=[n])

    def repeat(self, n: int):
        """Return the value repeated ``n`` times. Equivalent to ``s * n``."""
        return string_function(self._function_input(), ScalarFunction.REPEAT, 'Repeat ' + self._function_label(), extra_args=[n])

    def __mul__(self, n: int):
        """Repeat the value ``n`` times. Equivalent to ``repeat(n)``."""
        return self.repeat(n)

    def replace(self, from_str: str, to_str: str):
        """Replace all occurrences of ``from_str`` with ``to_str``. Equivalent to ``str.replace()``."""
        return string_function(self._function_input(), ScalarFunction.REPLACE, 'Replace ' + self._function_label(), extra_args=[from_str, to_str])

    def substring(self, start: int, length: int | None = None):
        """Return a substring using 0-based ``start`` index.

        ``substring(start)`` returns from ``start`` to end of string.
        ``substring(start, length)`` returns ``length`` characters from ``start``.
        Equivalent to ``s[start:]`` and ``s[start:start+length]`` respectively.
        """
        args = [start + 1] if length is None else [start + 1, length]
        return string_function(self._function_input(), ScalarFunction.SUBSTRING, 'Substring ' + self._function_label(), extra_args=args)

    def __getitem__(self, key):
        """Support Python slice syntax to produce string operations.

        Supported forms::

            s[:n]     → left(n)
            s[-n:]    → right(n)
            s[::-1]   → reverse()
            s[start:] → substring(start)
            s[a:b]    → substring(a, b - a)
        """
        if not isinstance(key, slice):
            raise TypeError("Text can be cut only with a range of characters, not a single position")
        start, stop, step = key.start, key.stop, key.step
        if step == -1 and start is None and stop is None:
            return self.reverse()
        if step is not None and step != 1:
            raise ValueError(f"Text cannot be cut with a step of {step}: only a step of 1, or -1 to reverse the whole text, is supported")
        if start is not None and start < 0 and stop is None:
            return self.right(-start)
        if start is None and stop is not None and stop >= 0:
            return self.left(stop)
        if start is not None and start >= 0:
            if stop is None:
                return self.substring(start)
            if stop > start:
                return self.substring(start, stop - start)
        where = (f"from {'the start' if start is None else start} to {'the end' if stop is None else stop}")
        raise ValueError(f"Text cannot be cut {where}: a range needs a start of 0 or more with a stop after it, a start with no stop, "
                         f"a stop of 0 or more with no start, or a negative start with no stop")


class NumericFunctions(Generic[N]):
    """Functions of a number. The user of this class provides ``_function_input()``, ``_function_label()`` and
    ``_number_kind``, whose function result (``NUMBER_KINDS``) holds a result of the same type as the input: ``abs``, ``ceil``, ``floor``,
    ``mod`` and ``round`` keep an integer an integer. ``sqrt``, ``power``, the logarithm, exponential and the
    trigonometric functions give a floating-point number, as SQL does."""

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...

    def _same_type(self, function: ScalarFunction, label: str, second_arg: int | float | None = None) -> N:
        return number_function_of(self)(self._function_input(), function, label, second_arg=second_arg)

    def abs(self):
        """Return the absolute value. Equivalent to ``abs(n)``."""
        return self._same_type(ScalarFunction.ABS, 'Abs ' + self._function_label())

    def ceil(self):
        """Return the smallest integer >= the value. Equivalent to ``math.ceil(n)``."""
        return self._same_type(ScalarFunction.CEILING, 'Ceil ' + self._function_label())

    def floor(self):
        """Return the largest integer <= the value. Equivalent to ``math.floor(n)``."""
        return self._same_type(ScalarFunction.FLOOR, 'Floor ' + self._function_label())

    def sqrt(self):
        """Return the square root. Equivalent to ``math.sqrt(n)``."""
        return double_function(self._function_input(), ScalarFunction.SQRT, 'Sqrt ' + self._function_label())

    def sin(self):
        """Return the sine of the value (in radians)."""
        return double_function(self._function_input(), ScalarFunction.SIN, 'Sin ' + self._function_label())

    def cos(self):
        """Return the cosine of the value (in radians)."""
        return double_function(self._function_input(), ScalarFunction.COS, 'Cos ' + self._function_label())

    def tan(self):
        """Return the tangent of the value (in radians)."""
        return double_function(self._function_input(), ScalarFunction.TAN, 'Tan ' + self._function_label())

    def asin(self):
        """Return the inverse sine, in radians."""
        return double_function(self._function_input(), ScalarFunction.ASIN, 'Asin ' + self._function_label())

    def acos(self):
        """Return the inverse cosine, in radians."""
        return double_function(self._function_input(), ScalarFunction.ACOS, 'Acos ' + self._function_label())

    def atan(self):
        """Return the inverse tangent, in radians."""
        return double_function(self._function_input(), ScalarFunction.ATAN, 'Atan ' + self._function_label())

    def atan2(self, x: int | float):
        """Return atan2(value, x), in radians."""
        return double_function(self._function_input(), ScalarFunction.ATAN2, 'Atan2 ' + self._function_label(), second_arg=x)

    def exp(self):
        """Return e raised to the value."""
        return double_function(self._function_input(), ScalarFunction.EXP, 'Exp ' + self._function_label())

    def log(self):
        """Return the natural logarithm of the value."""
        return double_function(self._function_input(), ScalarFunction.LOG, 'Log ' + self._function_label())

    def mod(self, n: int):
        """Return the modulo by ``n`` as it is defined in mathematics: never negative, and less than ``abs(n)`` (``-7`` mod ``3`` is 2). Equivalent to ``value % n`` in Python
        for a positive ``n``, and to ``mod`` in Pure; it is not SQL's ``MOD``, which has the sign of the value (``-1``)."""
        return self._same_type(ScalarFunction.MOD, 'Mod ' + self._function_label(), second_arg=n)

    def __mod__(self, n: int):
        """Return the modulo by ``n``, never negative. Equivalent to ``mod(n)``."""
        return self.mod(n)

    def power(self, n: int) -> 'IntegerFunctionOperation | DoubleFunctionOperation':
        """Return the value raised to the power of ``n``. Equivalent to ``value ** n``.

        An integer raised to a whole, non-negative ``n`` is an integer, as in Python. SQL's ``POWER`` gives a double, so
        the result is cast to ``BIGINT``. Any other power is a floating-point number."""
        label = 'Power ' + self._function_label()
        if _number_kind_of(self) is int and isinstance(n, int) and not isinstance(n, bool) and n >= 0:
            return IntegerFunctionOperation(self._function_input(), ScalarFunction.POWER, label, second_arg=n, cast='BIGINT')
        return double_function(self._function_input(), ScalarFunction.POWER, label, second_arg=n)

    def __pow__(self, n: int) -> 'IntegerFunctionOperation | DoubleFunctionOperation':
        """Return the value raised to the power of ``n``. Equivalent to ``power(n)``."""
        return self.power(n)

    def round(self, d: int | None = None):
        """Round to ``d`` decimal places. Equivalent to ``round(value, d)`` in Python: a value halfway between two numbers goes to the even one (``round(2.5)`` is 2,
        ``round(3.5)`` is 4), as in IEEE 754 and Pure, and not away from zero as SQL's ``ROUND`` does. A negative ``d`` rounds the tens, hundreds and so on.

        When ``d`` is omitted, rounds to the nearest integer, and a floating-point number gives an integer, as ``round(2.5)`` does in Python. SQL's ``ROUND`` gives
        a floating-point number, so the result is cast to ``BIGINT``.
        """
        if d is None and _number_kind_of(self) is float:
            return IntegerFunctionOperation(self._function_input(), ScalarFunction.ROUND, 'Round ' + self._function_label(), cast='BIGINT')
        return self._same_type(ScalarFunction.ROUND, 'Round ' + self._function_label(), second_arg=d)


# The kinds of number, one bundle each: what every expression that gives that kind has, written once and not in each of the classes of constants,
# columns, functions, arithmetic and aggregates. A bundle has no state and no ``__init__``, so it mixes into any of them. ``XKind`` is what the result of
# arithmetic or of an aggregate has; ``XValue`` has the functions of a number too (``abs``, ``round``), as a constant, a column and a function result do.
# Which function result and which aggregate are of the kind is in ``NUMBER_KINDS``.
class IntegerKind(Arithmetic[int], Orderable[int], Aggregates['IntegerAggregateOperation']):
    _number_kind = int


class DoubleKind(Arithmetic[float], Orderable[float], Aggregates['DoubleAggregateOperation']):
    _number_kind = float


class DecimalKind(Arithmetic[decimal.Decimal], Orderable[decimal.Decimal], Aggregates['DecimalAggregateOperation']):
    _number_kind = decimal.Decimal


class IntegerValue(NumericFunctions['IntegerFunctionOperation'], IntegerKind):
    pass


class DoubleValue(NumericFunctions['DoubleFunctionOperation'], DoubleKind):
    pass


class DecimalValue(NumericFunctions['DecimalFunctionOperation'], DecimalKind):
    pass


class _CalendarFunctions:
    """What a date and a datetime have the same way: the day of the year and the name of the day, a datetime as a date, and the most recent and the previous day of the week. The user of this class provides
    ``_function_input()`` and ``_function_label()``."""

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...

    def day_of_year(self) -> DateExtractOperation:
        """Extract the day of the year (1–366)."""
        return DateExtractOperation(self._function_input(), DatePart.DOY, 'Day Of Year ' + self._function_label())

    def day_of_week_name(self) -> 'StringFunctionOperation':
        """The name of the day of the week: ``Monday`` ... ``Sunday``."""
        return string_function(self._function_input(), ScalarFunction.DAY_NAME, 'Day Of Week Name ' + self._function_label())

    def date(self) -> DateTruncOperation:
        """The date part: a datetime without its time of day, as ``dt.date()``."""
        return DateTruncOperation(self._function_input(), DatePart.DAY, 'Date ' + self._function_label())

    def most_recent_day_of_week(self, day: 'DayOfWeek') -> RecentDayOfWeekOperation:
        """The date of ``day`` on or before this date: the date itself if it is that day."""
        return RecentDayOfWeekOperation(self._function_input(), day, True, 'Most Recent Day Of Week ' + self._function_label())

    def previous_day_of_week(self, day: 'DayOfWeek') -> RecentDayOfWeekOperation:
        """The date of ``day`` before this date: a week before, if it is that day."""
        return RecentDayOfWeekOperation(self._function_input(), day, False, 'Previous Day Of Week ' + self._function_label())


class DateFunctions(_CalendarFunctions):
    """Functions of a date: parts, the first day of a period, days, months and years added or taken away, and the
    difference between two dates. Shared by a date column and a date constant; the user of this class provides
    ``_function_input()`` and ``_function_label()``.

    Extract methods mirror ``datetime.date`` attributes::

        trade_date.year()   # d.year
        trade_date.month()  # d.month
        trade_date.day()    # d.day
        trade_date.week_of_year()   # d.isocalendar().week
        trade_date.quarter()  # (d.month - 1) // 3 + 1

    Arithmetic methods mirror ``datetime.timedelta`` addition/subtraction::

        trade_date.add_days(n)       # d + timedelta(days=n)
        trade_date.subtract_days(n)  # d - timedelta(days=n)

    Diff methods return the integer difference between the value and ``other``::

        trade_date.diff_days(other)   # (other - d).days
    """

    def _from_text(self, text: str) -> Any:
        """A date written as text, ``YYYY-MM-DD``, is the date."""
        return parse_date(text)

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...

    def first_day_of_week(self) -> DateTruncOperation:
        """The first day of the week the date falls in (a Monday)."""
        return DateTruncOperation(self._function_input(), DatePart.WEEK, 'First Day Of Week ' + self._function_label())

    def first_day_of_month(self) -> DateTruncOperation:
        """The first day of the month the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.MONTH, 'First Day Of Month ' + self._function_label())

    def first_day_of_quarter(self) -> DateTruncOperation:
        """The first day of the quarter the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.QUARTER, 'First Day Of Quarter ' + self._function_label())

    def first_day_of_year(self) -> DateTruncOperation:
        """The first day of the year the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.YEAR, 'First Day Of Year ' + self._function_label())

    def year(self) -> DateExtractOperation:
        """Extract the year. Equivalent to ``d.year``."""
        return DateExtractOperation(self._function_input(), DatePart.YEAR, 'Year ' + self._function_label())

    def month(self) -> DateExtractOperation:
        """Extract the month (1–12). Equivalent to ``d.month``."""
        return DateExtractOperation(self._function_input(), DatePart.MONTH, 'Month ' + self._function_label())

    def day(self) -> DateExtractOperation:
        """Extract the day of the month (1–31). Equivalent to ``d.day``."""
        return DateExtractOperation(self._function_input(), DatePart.DAY, 'Day ' + self._function_label())

    def quarter(self) -> DateExtractOperation:
        """Extract the quarter (1–4). Equivalent to ``(d.month - 1) // 3 + 1``."""
        return DateExtractOperation(self._function_input(), DatePart.QUARTER, 'Quarter ' + self._function_label())

    def week_of_year(self) -> DateExtractOperation:
        """Extract the ISO week of the year, 1 to 53, a week starting on a Monday. Equivalent to ``d.isocalendar().week``."""
        return DateExtractOperation(self._function_input(), DatePart.WEEK, 'Week Of Year ' + self._function_label())

    def day_of_week(self) -> DateExtractOperation:
        """Extract the ISO day of the week: Monday is 1 and Sunday is 7. Equivalent to ``d.isoweekday()``."""
        return DateExtractOperation(self._function_input(), DatePart.ISODOW, 'Day Of Week ' + self._function_label())

    def add_days(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Add ``n`` days. Equivalent to ``d + timedelta(days=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.DAY, True, 'Add Days ' + self._function_label())

    def add_months(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Add ``n`` calendar months."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MONTH, True, 'Add Months ' + self._function_label())

    def add_years(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Add ``n`` calendar years."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.YEAR, True, 'Add Years ' + self._function_label())

    def add_weeks(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Add ``n`` weeks. Equivalent to ``d + timedelta(weeks=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.WEEK, True, 'Add Weeks ' + self._function_label())

    def subtract_weeks(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Subtract ``n`` weeks."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.WEEK, False, 'Subtract Weeks ' + self._function_label())

    def subtract_days(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Subtract ``n`` days. Equivalent to ``d - timedelta(days=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.DAY, False, 'Subtract Days ' + self._function_label())

    def subtract_months(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Subtract ``n`` calendar months."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MONTH, False, 'Subtract Months ' + self._function_label())

    def subtract_years(self, n: int) -> 'DateArithmeticOperation[datetime.date]':
        """Subtract ``n`` calendar years."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.YEAR, False, 'Subtract Years ' + self._function_label())

    def __add__(self, td: datetime.timedelta):
        """Add a ``timedelta``. Equivalent to ``d + td``. Only day-precision timedeltas are supported."""
        if not isinstance(td, datetime.timedelta):
            return NotImplemented
        if td.seconds != 0 or td.microseconds != 0:
            raise ValueError("DateAttribute only supports day-precision timedelta; use DateTimeAttribute for sub-day offsets")
        return self.add_days(td.days)

    def __sub__(self, td: datetime.timedelta):
        """Subtract a ``timedelta``. Equivalent to ``d - td``. Only day-precision timedeltas are supported."""
        if not isinstance(td, datetime.timedelta):
            return NotImplemented
        if td.seconds != 0 or td.microseconds != 0:
            raise ValueError("DateAttribute only supports day-precision timedelta; use DateTimeAttribute for sub-day offsets")
        return self.subtract_days(td.days)

    def diff_days(self, other: datetime.date | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of days between the column value and ``other``. Equivalent to ``(other - d).days``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.DAY, 'Diff Days ' + self._function_label())

    def diff_weeks(self, other: datetime.date | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of weeks that start between the column value and ``other``, as a week starts on a Monday: from a Sunday to the
        next day is 1, and from a Monday to the Sunday after it is 0. It is negative when ``other`` is earlier."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.WEEK, 'Diff Weeks ' + self._function_label())

    def diff_months(self, other: datetime.date | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole calendar months between the column value and ``other``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.MONTH, 'Diff Months ' + self._function_label())

    def diff_years(self, other: datetime.date | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole calendar years between the column value and ``other``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.YEAR, 'Diff Years ' + self._function_label())


class DateTimeFunctions(_Operand, _CalendarFunctions):
    """Functions of a datetime: those of a date, with hour, minute and second granularity. Shared by a datetime column and
    a datetime constant; the user of this class provides ``_function_input()`` and ``_function_label()``.

    Extract methods mirror ``datetime.datetime`` attributes::

        ts.year()    # dt.year
        ts.month()   # dt.month
        ts.hour()    # dt.hour
        ts.minute()  # dt.minute
        ts.second()  # dt.second

    Arithmetic and diff methods work the same as for a date but also support hours, minutes, and seconds::

        ts.add_hours(n)       # dt + timedelta(hours=n)
        ts.subtract_hours(n)  # dt - timedelta(hours=n)
        ts.diff_seconds(other)
    """

    def _from_text(self, text: str) -> Any:
        """A datetime written as text, ``YYYY-MM-DD HH:MM:SS``, is the datetime, and a date, ``YYYY-MM-DD``, is the datetime at midnight."""
        return parse_datetime(text)

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...

    def first_day_of_week(self) -> DateTruncOperation:
        """The date of the first day of the week the date falls in (a Monday)."""
        return DateTruncOperation(self._function_input(), DatePart.WEEK, 'First Day Of Week ' + self._function_label())

    def first_day_of_month(self) -> DateTruncOperation:
        """The date of the first day of the month the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.MONTH, 'First Day Of Month ' + self._function_label())

    def first_day_of_quarter(self) -> DateTruncOperation:
        """The date of the first day of the quarter the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.QUARTER, 'First Day Of Quarter ' + self._function_label())

    def first_day_of_year(self) -> DateTruncOperation:
        """The date of the first day of the year the date falls in."""
        return DateTruncOperation(self._function_input(), DatePart.YEAR, 'First Day Of Year ' + self._function_label())

    def year(self) -> DateExtractOperation:
        """Extract the year. Equivalent to ``dt.year``."""
        return DateExtractOperation(self._function_input(), DatePart.YEAR, 'Year ' + self._function_label())

    def month(self) -> DateExtractOperation:
        """Extract the month (1–12). Equivalent to ``dt.month``."""
        return DateExtractOperation(self._function_input(), DatePart.MONTH, 'Month ' + self._function_label())

    def day(self) -> DateExtractOperation:
        """Extract the day of the month (1–31). Equivalent to ``dt.day``."""
        return DateExtractOperation(self._function_input(), DatePart.DAY, 'Day ' + self._function_label())

    def hour(self) -> DateExtractOperation:
        """Extract the hour (0–23). Equivalent to ``dt.hour``."""
        return DateExtractOperation(self._function_input(), DatePart.HOUR, 'Hour ' + self._function_label())

    def minute(self) -> DateExtractOperation:
        """Extract the minute (0–59). Equivalent to ``dt.minute``."""
        return DateExtractOperation(self._function_input(), DatePart.MINUTE, 'Minute ' + self._function_label())

    def second(self) -> DateExtractOperation:
        """Extract the second (0–59). Equivalent to ``dt.second``."""
        return DateExtractOperation(self._function_input(), DatePart.SECOND, 'Second ' + self._function_label())

    def microsecond(self) -> DateExtractOperation:
        """Extract the microseconds of the second (0–999999): the part after the whole second, as ``dt.microsecond`` is in Python. ``second()`` is
        the whole second, so 23:59:59.5 has second 59 and microsecond 500000. A time held to more than microseconds is cut to them, not rounded."""
        return DateExtractOperation(self._function_input(), DatePart.MICROSECOND, 'Microsecond ' + self._function_label())

    def quarter(self) -> DateExtractOperation:
        """Extract the quarter (1–4). Equivalent to ``(dt.month - 1) // 3 + 1``."""
        return DateExtractOperation(self._function_input(), DatePart.QUARTER, 'Quarter ' + self._function_label())

    def week_of_year(self) -> DateExtractOperation:
        """Extract the ISO week of the year, 1 to 53, a week starting on a Monday. Equivalent to ``dt.isocalendar().week``."""
        return DateExtractOperation(self._function_input(), DatePart.WEEK, 'Week Of Year ' + self._function_label())

    def day_of_week(self) -> DateExtractOperation:
        """Extract the ISO day of the week: Monday is 1 and Sunday is 7. Equivalent to ``dt.isoweekday()``."""
        return DateExtractOperation(self._function_input(), DatePart.ISODOW, 'Day Of Week ' + self._function_label())

    def add_days(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` days. Equivalent to ``dt + timedelta(days=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.DAY, True, 'Add Days ' + self._function_label(), holds_time=True)

    def add_months(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` calendar months."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MONTH, True, 'Add Months ' + self._function_label(), holds_time=True)

    def add_years(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` calendar years."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.YEAR, True, 'Add Years ' + self._function_label(), holds_time=True)

    def add_hours(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` hours. Equivalent to ``dt + timedelta(hours=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.HOUR, True, 'Add Hours ' + self._function_label(), holds_time=True)

    def add_minutes(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` minutes. Equivalent to ``dt + timedelta(minutes=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MINUTE, True, 'Add Minutes ' + self._function_label(), holds_time=True)

    def add_seconds(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` seconds. Equivalent to ``dt + timedelta(seconds=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.SECOND, True, 'Add Seconds ' + self._function_label(), holds_time=True)

    def add_weeks(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` weeks. Equivalent to ``dt + timedelta(weeks=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.WEEK, True, 'Add Weeks ' + self._function_label(), holds_time=True)

    def add_microseconds(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Add ``n`` microseconds. Equivalent to ``dt + timedelta(microseconds=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MICROSECOND, True, 'Add Microseconds ' + self._function_label(), holds_time=True)

    def subtract_weeks(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` weeks."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.WEEK, False, 'Subtract Weeks ' + self._function_label(), holds_time=True)

    def subtract_microseconds(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` microseconds."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MICROSECOND, False, 'Subtract Microseconds ' + self._function_label(), holds_time=True)

    def subtract_days(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` days. Equivalent to ``dt - timedelta(days=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.DAY, False, 'Subtract Days ' + self._function_label(), holds_time=True)

    def subtract_months(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` calendar months."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MONTH, False, 'Subtract Months ' + self._function_label(), holds_time=True)

    def subtract_years(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` calendar years."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.YEAR, False, 'Subtract Years ' + self._function_label(), holds_time=True)

    def subtract_hours(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` hours. Equivalent to ``dt - timedelta(hours=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.HOUR, False, 'Subtract Hours ' + self._function_label(), holds_time=True)

    def subtract_minutes(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` minutes. Equivalent to ``dt - timedelta(minutes=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.MINUTE, False, 'Subtract Minutes ' + self._function_label(), holds_time=True)

    def subtract_seconds(self, n: int) -> 'DateArithmeticOperation[datetime.datetime]':
        """Subtract ``n`` seconds. Equivalent to ``dt - timedelta(seconds=n)``."""
        return DateArithmeticOperation(self._function_input(), n, DatePart.SECOND, False, 'Subtract Seconds ' + self._function_label(), holds_time=True)

    def __add__(self, td: datetime.timedelta):
        """Add a ``timedelta``. Equivalent to ``dt + td``.

        Dispatches to the finest unit the timedelta represents:
        days → ``add_days``, hours → ``add_hours``, minutes → ``add_minutes``,
        seconds → ``add_seconds``.
        """
        if not isinstance(td, datetime.timedelta):
            return NotImplemented
        return self._timedelta_op(td, is_add=True)

    @overload
    def __sub__(self, other: datetime.timedelta) -> 'DateArithmeticOperation[datetime.datetime]': ...
    @overload
    def __sub__(self, other: 'datetime.datetime | DateTimeFunctions') -> 'IntervalOperation': ...
    def __sub__(self, other):
        """Subtract a ``timedelta``, giving a datetime (``dt - td``), or another datetime, giving the time between them as
        an IntervalOperation (``end - start``, a ``timedelta``)."""
        if isinstance(other, datetime.timedelta):
            return self._timedelta_op(other, is_add=False)
        if isinstance(other, datetime.datetime):
            return IntervalOperation(self._arithmetic_operand(), DateTimeConstantOperation(other))
        if isinstance(other, DateTimeFunctions) and isinstance(other, RelationalOperationElement):
            return IntervalOperation(self._arithmetic_operand(), other._arithmetic_operand())
        return NotImplemented

    def __rsub__(self, other: datetime.datetime) -> 'IntervalOperation':
        """A datetime minus this: ``datetime.datetime(2005, 1, 1) - ts``, the time between them."""
        if isinstance(other, datetime.datetime):
            return IntervalOperation(DateTimeConstantOperation(other), self._arithmetic_operand())
        return NotImplemented

    def _timedelta_op(self, td: datetime.timedelta, is_add: bool):
        microseconds = (td.days * 86400 + td.seconds) * 1_000_000 + td.microseconds
        if microseconds % 1_000_000 != 0:  # not a whole number of seconds
            return self.add_microseconds(microseconds) if is_add else self.subtract_microseconds(microseconds)
        total_seconds = microseconds // 1_000_000
        if total_seconds % 86400 == 0:
            n = total_seconds // 86400
            return self.add_days(n) if is_add else self.subtract_days(n)
        if total_seconds % 3600 == 0:
            n = total_seconds // 3600
            return self.add_hours(n) if is_add else self.subtract_hours(n)
        if total_seconds % 60 == 0:
            n = total_seconds // 60
            return self.add_minutes(n) if is_add else self.subtract_minutes(n)
        return self.add_seconds(total_seconds) if is_add else self.subtract_seconds(total_seconds)

    def diff_days(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of days between the column value and ``other``. Equivalent to ``(other - dt).days``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.DAY, 'Diff Days ' + self._function_label())

    def diff_weeks(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of weeks that start between the column value and ``other``, as a week starts on a Monday: from a Sunday to the
        next day is 1, and from a Monday to the Sunday after it is 0. It is negative when ``other`` is earlier."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.WEEK, 'Diff Weeks ' + self._function_label())

    def diff_months(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole calendar months between the column value and ``other``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.MONTH, 'Diff Months ' + self._function_label())

    def diff_years(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole calendar years between the column value and ``other``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.YEAR, 'Diff Years ' + self._function_label())

    def diff_hours(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole hours between the column value and ``other``. Equivalent to ``int((other - dt).total_seconds() // 3600)``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.HOUR, 'Diff Hours ' + self._function_label())

    def diff_minutes(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole minutes between the column value and ``other``. Equivalent to ``int((other - dt).total_seconds() // 60)``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.MINUTE, 'Diff Minutes ' + self._function_label())

    def diff_seconds(self, other: datetime.datetime | RelationalOperationElement) -> DateDiffOperation:
        """Return the number of whole seconds between the column value and ``other``. Equivalent to ``int((other - dt).total_seconds())``."""
        return DateDiffOperation(self._function_input(), _diff_other(other), DatePart.SECOND, 'Diff Seconds ' + self._function_label())


class StringPredicates(_Operand):
    """Pattern tests on an expression that holds text, as on a column: ``f.name().upper().starts_with("AC")``,
    ``f.name().join(",").contains("John")``."""

    def _like(self, pattern: str) -> 'ComparisonOperation':
        return ComparisonOperation(self._arithmetic_operand(), ComparisonOperator.LIKE,
                                   StringConstantOperation(pattern))

    def regex_search(self, pattern: str) -> 'ComparisonOperation':
        """The text has a match for the regular expression anywhere in it, as Python's ``re.search``:
        ``f.comment().regex_search("Customer.*Complaints")``."""
        return ComparisonOperation(self._arithmetic_operand(), ComparisonOperator.REGEX_SEARCH,
                                   StringConstantOperation(pattern))

    def regex_fullmatch(self, pattern: str) -> 'ComparisonOperation':
        """The whole text matches the regular expression, as Python's ``re.fullmatch``: the pattern is held in a group between the
        start and the end of the text, so that ``Corp|Ltd`` is read as one of the two and not as a start or an end."""
        return ComparisonOperation(self._arithmetic_operand(), ComparisonOperator.REGEX_SEARCH,
                                   StringConstantOperation(f"^({pattern})$"))

    def contains(self, value: str) -> 'ComparisonOperation':
        return self._like(f"%{escape_like(value)}%")

    def starts_with(self, prefix: str) -> 'ComparisonOperation':
        return self._like(f"{escape_like(prefix)}%")

    def ends_with(self, suffix: str) -> 'ComparisonOperation':
        return self._like(f"%{escape_like(suffix)}")


# The bundles of the other types, for what is the same in the classes that give that type. A string is compared for equality and has no order (StringKind);
# with its functions and aggregates, a constant and a function result have (StringValue). A date and a datetime have their functions and an order
# (DateValue, DateTimeValue), and an interval has an order and its own smallest and largest (IntervalKind), in every class that gives one. How a class gets
# its aggregates is its own where it differs: a constant has the untyped ones, and a column or an aggregate its own.
class StringKind(Equatable[str], StringPredicates):
    pass


class StringValue(StringFunctions, StringKind, Aggregates['UntypedAggregateOperation']):
    pass


class DateValue(DateFunctions, Orderable[datetime.date]):
    pass


class DateTimeValue(DateTimeFunctions, Orderable[datetime.datetime | datetime.date]):
    pass


class IntervalKind(Orderable[datetime.timedelta], Extremes['IntervalAggregateOperation']):
    pass


class ConstantOperation(RelationalOperationElement, Aliasable, Sortable):
    """A fixed value. A number has aggregates of its own kind (``constant(1).sum()`` is an integer); a text, date or
    boolean has untyped ones. A constant has the functions a column of its type has: ``constant("Hello").length()``,
    ``constant(16).sqrt()``. A function of a constant is applied to the constant and named for the function and the value."""

    def __init__(self):
        super().__init__()

    def _function_input(self) -> 'ConstantOperation':
        return self

    def _function_label(self) -> str:
        return str(getattr(self, "value"))

class IntegerConstantOperation(ConstantOperation, IntegerValue):
    value:int

    def __init__(self, value:int):
        super().__init__()
        self.value = value

class DoubleConstantOperation(ConstantOperation, DoubleValue):
    """A double-precision number: what Python calls a ``float`` is an IEEE 754 double, as SQL's ``DOUBLE PRECISION``."""
    value:float

    def __init__(self, value:float):
        super().__init__()
        if not math.isfinite(value):  # SQL has no literal for NaN or infinity that every database reads
            raise ValueError("A number in a query must be finite, not NaN or infinity")
        self.value = value

class StringConstantOperation(ConstantOperation, StringValue):
    """A text constant, which has the string functions and pattern tests of a text column, and joins with ``+``."""
    value:str

    def __init__(self, value:str):
        super().__init__()
        self.value = value

    def __add__(self, other):
        return concat(self, other)

    def __radd__(self, other):
        return concat(other, self)

class DateConstantOperation(ConstantOperation, DateValue, Aggregates['UntypedAggregateOperation']):
    value:datetime.date

    def __init__(self, value:datetime.date):
        super().__init__()
        self.value = value


class DateTimeConstantOperation(ConstantOperation, DateTimeValue, Aggregates['UntypedAggregateOperation']):
    value:datetime.datetime

    def __init__(self, value:datetime.datetime):
        super().__init__()
        self.value = value

class CurrentDateOperation(ConstantOperation, DateValue):
    """The date of the day the query runs, as ``today()`` gives it."""

    def _function_label(self) -> str:
        return 'Today'


class CurrentTimestampOperation(ConstantOperation, DateTimeValue):
    """The time the query runs, as ``now()`` gives it."""

    def _function_label(self) -> str:
        return 'Now'


class IntervalConstantOperation(ConstantOperation, IntervalKind):
    """A fixed length of time, a ``timedelta``."""
    value: datetime.timedelta

    def __init__(self, value: datetime.timedelta):
        super().__init__()
        self.value = value


class DecimalConstantOperation(ConstantOperation, DecimalValue):
    value: decimal.Decimal

    def __init__(self, value: decimal.Decimal):
        super().__init__()
        if isinstance(value, decimal.Decimal) and not value.is_finite():
            raise ValueError("A number in a query must be finite, not NaN or infinity")
        self.value = value

class BooleanConstantOperation(ConstantOperation, Equatable[bool], Aggregates['UntypedAggregateOperation']):
    value:bool

    def __init__(self, value:bool):
        super().__init__()
        self.value = value


def negated(constant: 'ConstantOperation') -> 'ConstantOperation':
    """A number with the opposite sign, of the same kind."""
    if isinstance(constant, IntegerConstantOperation):
        return IntegerConstantOperation(-constant.value)
    if isinstance(constant, DoubleConstantOperation):
        return DoubleConstantOperation(-constant.value)
    if isinstance(constant, DecimalConstantOperation):
        return DecimalConstantOperation(-constant.value)
    raise TypeError(f"{type(constant).__name__} is not a number")


class UnaryOperation(Operation):
    element: RelationalOperationElement

    def __init__(self, element: RelationalOperationElement):
        super().__init__()
        self.element = element


class BinaryOperation(Operation):
    left: RelationalOperationElement
    right: RelationalOperationElement

    def __init__(self, left: RelationalOperationElement, right: RelationalOperationElement):
        super().__init__()
        self.left = left
        self.right = right


class IsNullOperation(UnaryOperation, Condition):
    pass


class IsNotNullOperation(UnaryOperation, Condition):
    pass


class NotOperation(UnaryOperation, Condition):
    """The condition does not hold: ``NOT (element)``. Negating it again gives the condition."""

    def __invert__(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return self.element


class InOperation(UnaryOperation, Condition):
    """The element is one of ``values`` (``element IN (...)``)."""
    values: list[ConstantOperation]

    def __init__(self, element: RelationalOperationElement, values: list[ConstantOperation]):
        super().__init__(element)
        self.values = values


class NotInOperation(UnaryOperation, Condition):
    """The element is none of ``values`` (``element NOT IN (...)``)."""
    values: list[ConstantOperation]

    def __init__(self, element: RelationalOperationElement, values: list[ConstantOperation]):
        super().__init__(element)
        self.values = values


class ComparisonOperator(Enum):
    EQUAL = 1
    NOT_EQUAL = 2
    LESS_THAN = 3
    GREATER_THAN = 4
    LESS_THAN_OR_EQUAL_TO = 5
    GREATER_THAN_OR_EQUAL_TO = 6
    LIKE = 7
    NOT_LIKE = 8
    REGEX_SEARCH = 9


# The character that makes the next one literal in a LIKE pattern built from a value (contains, starts_with, ...).
LIKE_ESCAPE = '!'


def escape_like(value: str) -> str:
    """``value`` as part of a LIKE pattern that matches it literally: %, _ and the escape character itself would
    otherwise be wildcards."""
    return value.replace(LIKE_ESCAPE, LIKE_ESCAPE * 2).replace('%', LIKE_ESCAPE + '%').replace('_', LIKE_ESCAPE + '_')


class ComparisonOperation(BinaryOperation, Condition, Membership[bool]):
    operator: ComparisonOperator

    def __init__(self, left: RelationalOperationElement, op: ComparisonOperator, right: RelationalOperationElement):
        super().__init__(left, right)
        self.operator = op


class LogicalOperator(Enum):
    AND = 1
    OR = 2


class LogicalOperation(BinaryOperation, Condition, Membership[bool]):
    operator: LogicalOperator

    def __init__(self, left: RelationalOperationElement, op: LogicalOperator, right: RelationalOperationElement):
        super().__init__(left, right)
        self.operator = op


def constant_of(value) -> 'ConstantOperation | None':
    """A Python value as the constant that holds it, of the kind its type says, or None for a value that no constant holds."""
    if isinstance(value, bool):  # before int: bool is a subclass of int
        return BooleanConstantOperation(value)
    if isinstance(value, int):
        return IntegerConstantOperation(value)
    if isinstance(value, float):
        return DoubleConstantOperation(value)
    if isinstance(value, decimal.Decimal):
        return DecimalConstantOperation(value)
    if isinstance(value, str):
        return StringConstantOperation(value)
    if isinstance(value, datetime.datetime):  # before date: datetime is a subclass of date
        return DateTimeConstantOperation(value)
    if isinstance(value, datetime.date):
        return DateConstantOperation(value)
    if isinstance(value, datetime.timedelta):
        return IntervalConstantOperation(value)
    return None


def _value_operand(value) -> 'ConstantOperation':
    """A Python value as the constant it compares with."""
    operand = constant_of(value)
    if operand is None:
        raise TypeError("A value to compare with must be a boolean, number, text, date, datetime or interval")
    return operand


class ArithmeticOperation(BinaryOperation, Sortable):
    """``left operator right`` on numbers, e.g. ``price * quantity``. What it can be compared with and have done to it
    depends on the kind of number it gives, so that is a subclass: Integer, Double or Decimal ArithmeticOperation, or
    UntypedArithmeticOperation when the kind of an operand is not known."""
    operator: ArithmeticOperator
    integer_operands: bool = False  # both operands are integers: a division of them is a double, though some SQL gives an integer

    def __init__(self, left: RelationalOperationElement, operator: ArithmeticOperator,
                 right: RelationalOperationElement, display_name: str | None = None):
        super().__init__(left, right)
        self.operator = operator
        self.display_name = display_name


class UntypedArithmeticOperation(ArithmeticOperation, Arithmetic[Any], Comparable, Aggregates['UntypedAggregateOperation']):
    """Arithmetic with an operand of unknown kind, so it takes any comparison."""


class IntegerArithmeticOperation(ArithmeticOperation, IntegerKind):
    """``+ - *`` of integers: an integer. Its sum, minimum and maximum are integers."""


class DoubleArithmeticOperation(ArithmeticOperation, DoubleKind):
    """Arithmetic with a double, or a division: a double."""


class DecimalArithmeticOperation(ArithmeticOperation, DecimalKind):
    """``+ - *`` of decimals, or of a decimal and an integer: a decimal."""


_ARITHMETIC_RESULTS: 'dict[type | None, type[ArithmeticOperation]]' = {
    None: UntypedArithmeticOperation, int: IntegerArithmeticOperation, float: DoubleArithmeticOperation,
    decimal.Decimal: DecimalArithmeticOperation,
}


class ConcatOperation(Operation, StringKind, Sortable):
    """Text joined end to end: ``first + " " + last``. NULL in any part makes the whole NULL, as with SQL's ``||``.
    It is text, so it is compared for equality with text and has no order, as a string column has none."""
    parts: list[RelationalOperationElement]

    def __init__(self, parts: list[RelationalOperationElement], display_name: str | None = None):
        super().__init__()
        self.parts = parts
        self.display_name = display_name

    def __add__(self, other) -> 'ConcatOperation':
        return concat(self, other)

    def __radd__(self, other) -> 'ConcatOperation':
        return concat(other, self)


def concat(left, right) -> ConcatOperation:
    """``left + right`` for text. A string is a constant; a concatenation on either side is flattened into one."""
    def parts_of(value) -> list[RelationalOperationElement]:
        if isinstance(value, ConcatOperation):
            return value.parts
        if isinstance(value, str):
            return [StringConstantOperation(value)]
        if isinstance(value, RelationalOperationElement):
            return [value._arithmetic_operand()]
        raise TypeError(f"Joining needs text on each side, but one side is of type {type_name(value)}")
    return ConcatOperation([*parts_of(left), *parts_of(right)])



class IntervalOperation(ArithmeticOperation, IntervalKind):
    """The time between two datetimes, ``left - right``, as Python's ``datetime - datetime`` is a ``timedelta``: an interval.
    It is ordered as an interval, so it is compared with a ``timedelta`` or another interval, and its minimum and maximum
    are intervals. Only these: an interval is not a number, so it has no arithmetic."""

    def __init__(self, left: RelationalOperationElement, right: RelationalOperationElement, display_name: str | None = None):
        super().__init__(left, ArithmeticOperator.SUBTRACT, right, display_name)


class CaseOperation(Operation, Aggregates['UntypedAggregateOperation']):
    """``CASE WHEN condition THEN then ELSE default END``; without a ``default`` the value is NULL."""

    def __init__(self, condition: RelationalOperationElement, then: RelationalOperationElement,
                 default: RelationalOperationElement | None = None, display_name: str | None = None):
        super().__init__()
        self.condition = condition
        self.then = then
        self.default = default
        self.display_name = display_name


class AggregateOperator(Enum):
    COUNT = 1
    SUM = 2
    MIN = 3
    MAX = 4
    AVERAGE = 5
    STRING_AGG = 6
    COUNT_DISTINCT = 7
    STDDEV_SAMP = 8
    STDDEV_POP = 9
    VAR_SAMP = 10
    VAR_POP = 11
    BOOL_AND = 12
    BOOL_OR = 13
    PERCENTILE_CONT = 14
    PERCENTILE_DISC = 15


class WindowSpecification(RelationalOperationElement):
    """The ``OVER (PARTITION BY ... ORDER BY ...)`` of a window function: the expressions it partitions by and the sorts it orders by."""

    def __init__(self, partition_by=None, order_by=None):
        super().__init__()
        self.partition_by = partition_by or []
        self.order_by = order_by or []


class AggregateOperation(UnaryOperation, Sortable):
    """An aggregate of an expression. What it can then be compared with or have done to it depends on the type it gives,
    so that is a subclass: Integer, Double, Decimal, String, Boolean, Date or DateTime AggregateOperation, or
    UntypedAggregateOperation when the type of what it aggregates is not known."""
    operator: AggregateOperator

    def __init__(self, element: RelationalOperationElement, operator: AggregateOperator, display_name: str | None = None,
                 window=None, separator: str | None = None, order_by: list | None = None,
                 fraction: float | None = None, from_largest: bool = False):
        super().__init__(element)
        self.operator = operator
        self.display_name = display_name
        self.window = window
        # for STRING_AGG: what goes between the values, and the order they are joined in
        self.separator = separator
        self.order_by = order_by or []
        # for PERCENTILE_CONT and PERCENTILE_DISC: the fraction (0 to 1) of the values that fall below the result, and whether they are
        # read from the smallest value, or from the largest
        self.fraction = fraction
        self.from_largest = from_largest

    def over(self, partition_by=None, order_by=None):
        if self.operator in (AggregateOperator.PERCENTILE_CONT, AggregateOperator.PERCENTILE_DISC):
            raise ValueError("A percentile is worked out over a group of rows, so it cannot be given a window")
        return type(self)(self.element, self.operator, self.display_name,
                          WindowSpecification(partition_by, order_by), self.separator, self.order_by)


class UntypedAggregateOperation(AggregateOperation, Arithmetic[Any], Comparable, StringPredicates):
    """An aggregate of an expression whose type is not known here, so it takes any comparison."""


class IntegerAggregateOperation(AggregateOperation, IntegerKind):
    """An aggregate that gives a whole number: a count, or the sum, minimum or maximum of an integer."""


class DoubleAggregateOperation(AggregateOperation, DoubleKind):
    """An aggregate that gives a floating-point number: an average, standard deviation or variance, or the sum, minimum
    or maximum of a double."""


class DecimalAggregateOperation(AggregateOperation, DecimalKind):
    """The sum, minimum or maximum of a decimal."""


class StringAggregateOperation(AggregateOperation, StringFunctions, StringKind, Extremes['StringAggregateOperation']):
    """Text: the values of a group joined, or the minimum or maximum of text. It has the functions of text, applied to the text of each group:
    ``f.name().join(",").upper()``."""

    def _function_input(self):
        return self

    def _function_label(self) -> str:
        return self.display_name or self.operator.name.title()

    def join(self, separator: str = "", order_by: list | None = None) -> 'StringAggregateOperation':
        """The text of each group joined again over the groups of the query, with ``separator`` between them, in the order of ``order_by``:
        ``employees().first_name().join("*").join("-")`` joins the names of each firm's employees with ``*``, then the firms' with ``-``."""
        return StringAggregateOperation(self, AggregateOperator.STRING_AGG, 'Join Expression',
                                        separator=separator, order_by=order_by)


class BooleanAggregateOperation(AggregateOperation, Equatable[bool]):
    """Whether every row of a group, or any row, holds."""


class DateAggregateOperation(AggregateOperation, Orderable[datetime.date], Extremes['DateAggregateOperation']):
    """The earliest or latest date of a group."""

    _value_kind = "date or datetime"

    def _from_text(self, text: str) -> Any:
        """Text compared with it is read as a date is."""
        return parse_date(text)

class DateTimeAggregateOperation(AggregateOperation, Orderable[datetime.datetime | datetime.date], Extremes['DateTimeAggregateOperation']):
    """The earliest or latest datetime of a group."""

    _value_kind = "date or datetime"

    def _from_text(self, text: str) -> Any:
        """Text compared with it is read as a datetime is."""
        return parse_datetime(text)

class IntervalAggregateOperation(AggregateOperation, IntervalKind):
    """The shortest or longest interval of a group."""


class ScalarFunction(Enum):
    ABS = 1
    CEILING = 2
    FLOOR = 3
    MOD = 4
    POWER = 5
    SQRT = 6
    ROUND = 7
    UPPER = 8
    LOWER = 9
    TRIM = 10
    LTRIM = 11
    RTRIM = 12
    LENGTH = 13
    REVERSE = 14
    LEFT = 15
    RIGHT = 16
    REPEAT = 17
    REPLACE = 18
    SUBSTRING = 19
    COALESCE = 20
    SIN = 21
    COS = 22
    TAN = 23
    ASIN = 24
    ACOS = 25
    ATAN = 26
    ATAN2 = 27
    EXP = 28
    LOG = 29
    DAY_NAME = 30
    COSINE_DISTANCE = 31
    L2_DISTANCE = 32
    INNER_PRODUCT = 33


class WindowFunction(Enum):
    ROW_NUMBER = 1
    RANK = 2
    DENSE_RANK = 3
    NTILE = 4
    LAG = 5
    LEAD = 6
    FIRST_VALUE = 7
    LAST_VALUE = 8
    CUME_DIST = 9
    PERCENT_RANK = 10


class WindowFunctionOperation(Operation, Sortable):
    element: RelationalOperationElement | None

    def __init__(self, element: RelationalOperationElement | None, function: WindowFunction,
                 display_name: str | None = None, second_arg: int | float | None = None, extra_args: list | None = None, window=None):
        super().__init__()
        self.element = element
        self.function = function
        self.display_name = display_name
        self.second_arg = second_arg
        self.extra_args = extra_args or []
        self.window = window

    def over(self, partition_by=None, order_by=None):
        return WindowFunctionOperation(self.element, self.function, self.display_name,
                                       second_arg=self.second_arg, extra_args=list(self.extra_args),
                                       window=WindowSpecification(partition_by, order_by if order_by is not None else (self.window.order_by if self.window else None)))


class ScalarFunctionOperation(UnaryOperation, Sortable):
    """A scalar function applied to an expression. What it can then be compared with, or have done to it, depends on
    the type it gives, so that is a subclass below: StringFunctionOperation,
    IntegerFunctionOperation, DoubleFunctionOperation, DecimalFunctionOperation. One whose type is not known
    (``COALESCE`` of a date) is an UntypedFunctionOperation."""

    def __init__(self, element: RelationalOperationElement, function: ScalarFunction,
                 display_name: str | None = None, second_arg: int | float | None = None, extra_args: list | None = None,
                 cast: str | None = None):
        super().__init__(element)
        self.function = function
        self.display_name = display_name
        self.second_arg = second_arg
        self.extra_args = extra_args or []
        # a SQL type to cast the result to, for a function SQL gives a floating-point number that is a whole number here
        self.cast = cast


class DatePart(Enum):
    YEAR = 'YEAR'
    MONTH = 'MONTH'
    DAY = 'DAY'
    HOUR = 'HOUR'
    MINUTE = 'MINUTE'
    SECOND = 'SECOND'
    QUARTER = 'QUARTER'
    WEEK = 'WEEK'
    ISODOW = 'ISODOW'
    DOY = 'DOY'
    MICROSECOND = 'MICROSECOND'


class DayOfWeek(Enum):
    """A day of the week, numbered as ISO does: Monday is 1 and Sunday is 7."""
    MONDAY = 1
    TUESDAY = 2
    WEDNESDAY = 3
    THURSDAY = 4
    FRIDAY = 5
    SATURDAY = 6
    SUNDAY = 7


class DateExtractOperation(UnaryOperation, Sortable, Orderable[int]):
    """A part of a date or time (year, month, hour, ...), as an integer."""

    def __init__(self, element: RelationalOperationElement, part: DatePart, display_name: str | None = None):
        super().__init__(element)
        self.part = part
        self.display_name = display_name


class DateTruncOperation(UnaryOperation, Sortable, Orderable[datetime.date]):
    """The first day of the week, month, quarter or year that the date falls in, as a date."""

    _value_kind = "date or datetime"

    def _from_text(self, text: str) -> Any:
        return parse_date(text)

    def __init__(self, element: RelationalOperationElement, part: DatePart, display_name: str | None = None):
        super().__init__(element)
        self.part = part
        self.display_name = display_name


class RecentDayOfWeekOperation(DateTruncOperation):
    """The date of a day of the week on or before a date (``inclusive``: the date itself if it is that day), or strictly before it."""

    def __init__(self, element: RelationalOperationElement, day: DayOfWeek, inclusive: bool, display_name: str | None = None):
        super().__init__(element, DatePart.DAY, display_name)
        self.day = day
        self.inclusive = inclusive


class DateArithmeticOperation(UnaryOperation, Sortable, Orderable[T]):
    """A date or datetime moved by an amount of time. It is a ``T``, the type it is moved from: a date stays a date, a
    datetime a datetime."""

    _value_kind = "date or datetime"

    def __init__(self, element: RelationalOperationElement, n: int, unit: DatePart,
                 is_add: bool = True, display_name: str | None = None, holds_time: bool = False):
        super().__init__(element)
        self.holds_time = holds_time
        self.n = n
        self.unit = unit
        self.is_add = is_add
        self.display_name = display_name

    def _from_text(self, text: str) -> Any:
        """Text compared with a date moved by an amount is a date if it was moved from a date, and a datetime if from a datetime."""
        return parse_datetime(text) if self.holds_time else parse_date(text)


class DateDiffOperation(UnaryOperation, Sortable, Orderable[int]):
    """The whole number of days, months, ... between a date or time and another."""

    def __init__(self, element: RelationalOperationElement, other, unit: DatePart, display_name: str | None = None):
        super().__init__(element)
        self.other = other
        self.unit = unit
        self.display_name = display_name


def string_function(element, function: ScalarFunction, label: str | None = None, second_arg: int | float | None = None,
                    extra_args: list | None = None) -> 'StringFunctionOperation':
    """A function that gives text, applied to ``element``."""
    return StringFunctionOperation(element, function, label, second_arg=second_arg, extra_args=extra_args)


def integer_function(element, function: ScalarFunction, label: str | None = None, second_arg: int | float | None = None,
                     extra_args: list | None = None) -> 'IntegerFunctionOperation':
    """A function that gives a whole number, applied to ``element``."""
    return IntegerFunctionOperation(element, function, label, second_arg=second_arg, extra_args=extra_args)


def double_function(element, function: ScalarFunction, label: str | None = None, second_arg: int | float | None = None,
                    extra_args: list | None = None, cast: str | None = None) -> 'DoubleFunctionOperation':
    """A function that gives a floating-point number, applied to ``element``."""
    return DoubleFunctionOperation(element, function, label, second_arg=second_arg, extra_args=extra_args, cast=cast)


def _label_of(operation: ScalarFunctionOperation) -> str:
    return operation.display_name or operation.function.name.title()


class _Result:
    """What a function result gives its own functions: it is their input, and their label is its own name."""

    def _function_input(self):
        return self

    def _function_label(self) -> str:
        assert isinstance(self, ScalarFunctionOperation), f"{type(self).__name__} is not a scalar function"
        return _label_of(self)


class StringFunctionOperation(_Result, StringValue, ScalarFunctionOperation):
    """A function that gives text, which has the string functions too: ``f.name().upper().length()``. It is compared
    for equality with text, as a string column is, and has no order."""

    def __add__(self, other):
        return concat(self, other)

    def __radd__(self, other):
        return concat(other, self)


class IntegerFunctionOperation(_Result, IntegerValue, ScalarFunctionOperation):
    """A function that gives a whole number (``length``, or ``abs`` of an integer): compared with integers."""


class DoubleFunctionOperation(_Result, DoubleValue, ScalarFunctionOperation):
    """A function that gives a floating-point number (``sqrt``, ``power``, or ``abs`` of a double)."""


class DecimalFunctionOperation(_Result, DecimalValue, ScalarFunctionOperation):
    """A function that gives a decimal (``abs`` of a decimal column)."""




class VectorValue:
    """The vector that a vector column is compared with: finite numbers, in order. It is made from any list, tuple or numpy array of numbers."""

    def __init__(self, values):
        numbers = [float(value) for value in values]
        if not numbers:
            raise ValueError("A vector must have at least one number")
        if not all(math.isfinite(number) for number in numbers):
            raise ValueError("The numbers of a vector must be finite, not NaN or infinity")
        self.values = tuple(numbers)

    def __len__(self) -> int:
        return len(self.values)

    def __eq__(self, other) -> bool:
        return isinstance(other, VectorValue) and self.values == other.values

    def __hash__(self) -> int:
        return hash(self.values)

    def __repr__(self) -> str:
        return f"VectorValue({list(self.values)})"


VECTOR_METRICS = {ScalarFunction.COSINE_DISTANCE, ScalarFunction.L2_DISTANCE, ScalarFunction.INNER_PRODUCT}


class VectorFunctions:
    """Functions of a vector, a column of embeddings. Each compares the column with a vector of the same length and gives a number, which is then
    an ordinary number of the query: it can be selected, compared, ordered by or grouped on. The user of this class provides ``_function_input()``,
    ``_function_label()`` and ``dimension()``, the length of the vectors of the column (None if it is not known)."""

    if TYPE_CHECKING:  # provided by the class this is mixed into; declared here only, so it does not hide the real one
        def _function_input(self) -> Any: ...
        def _function_label(self) -> str: ...
        def dimension(self) -> int | None: ...

    def _compare(self, function: ScalarFunction, label: str, vector) -> 'DoubleFunctionOperation':
        value = vector if isinstance(vector, VectorValue) else VectorValue(vector)
        dimension = self.dimension()
        if dimension is not None and len(value) != dimension:
            raise ValueError(f'The vector given has {len(value)} numbers, but the column "{self._function_label()}" has vectors of {dimension}')
        return double_function(self._function_input(), function, f'{label} {self._function_label()}', extra_args=[value])

    def cosine_distance(self, vector) -> 'DoubleFunctionOperation':
        """The cosine distance to ``vector``: 0 for the same direction, 1 for a right angle, 2 for opposite directions (1 minus the cosine similarity).
        The nearest rows have the smallest distance."""
        return self._compare(ScalarFunction.COSINE_DISTANCE, 'Cosine Distance', vector)

    def l2_distance(self, vector) -> 'DoubleFunctionOperation':
        """The Euclidean distance to ``vector``: ``numpy.linalg.norm(a - b)``. The nearest rows have the smallest distance."""
        return self._compare(ScalarFunction.L2_DISTANCE, 'L2 Distance', vector)

    def inner_product(self, vector) -> 'DoubleFunctionOperation':
        """The inner (dot) product with ``vector``: ``numpy.dot(a, b)``. It is a similarity, so the nearest rows have the largest value."""
        return self._compare(ScalarFunction.INNER_PRODUCT, 'Inner Product', vector)
NUMBER_KINDS.update({
    int: NumberKind(IntegerFunctionOperation, IntegerAggregateOperation),
    float: NumberKind(DoubleFunctionOperation, DoubleAggregateOperation),
    decimal.Decimal: NumberKind(DecimalFunctionOperation, DecimalAggregateOperation),
})


class Relation:
    """Something rows are read from: it has columns. A table, a view and a query are relations; a table
    and a view also have a name (a NamedRelation). A column is a RelationalOperationElement: a table's are
    its Columns, a query's are the expressions it shows."""
    columns: Sequence[RelationalOperationElement]

    def __init__(self, columns: Sequence[RelationalOperationElement]):
        self.columns = columns


class NamedRelation(Relation):
    """A relation that has a name: a table or a view."""

    def __init__(self, name: str, columns: Sequence[RelationalOperationElement]):
        Relation.__init__(self, columns)
        self.name = name

    @property
    def qualified_name(self) -> str:
        """What the relation is called where it is read: a table's name with its schema's."""
        return self.name


class MilestoningScheme:
    def __init__(self, name: str, processing_start: str | None = None, processing_end: str | None = None,
                 business_date: str | None = None, business_date_from: str | None = None,
                 business_date_to: str | None = None, processing_infinite_datetime: str | None = None,
                 processing_datetime: str | None = None, business_infinite_datetime: str | None = None):
        self.name = name
        self.processing_start = processing_start
        self.processing_end = processing_end
        self.business_date = business_date
        self.business_date_from = business_date_from
        self.business_date_to = business_date_to
        # what the end of a row that has not ended holds on each axis: a datetime or a date, or ``None`` for NULL
        self.processing_infinite_datetime = processing_infinite_datetime
        self.business_infinite_datetime = business_infinite_datetime
        # a single datetime column that holds the processing time a row was taken at (a processing snapshot)
        self.processing_datetime = processing_datetime

    def kind(self) -> str:
        """Which of the supported milestonings the columns of this scheme are: ``processing_only``, ``business_date``,
        ``business_date_processing``, ``bitemporal``, ``business_date_range`` or ``processing_snapshot``. Any other set of columns is
        refused: a range has both its ends, a business date is not beside a business range, and a processing snapshot is not beside
        any other column."""
        processing = (self.processing_start is not None, self.processing_end is not None)
        business_range = (self.business_date_from is not None, self.business_date_to is not None)
        if len(set(processing)) == 2:
            raise ValueError(f"milestoning scheme '{self.name}': a processing range has both processing_start and processing_end")
        if len(set(business_range)) == 2:
            raise ValueError(f"milestoning scheme '{self.name}': a business range has both business_date_from and business_date_to")
        has_processing, has_range, has_date = processing[0], business_range[0], self.business_date is not None
        if has_date and has_range:
            raise ValueError(f"milestoning scheme '{self.name}': a business date (business_date) or a business range "
                             f"(business_date_from and business_date_to), not both")
        if self.processing_datetime is not None:
            others = [name for name, value in (
                ("processing_start", self.processing_start), ("processing_end", self.processing_end), ("business_date", self.business_date),
                ("business_date_from", self.business_date_from), ("business_date_to", self.business_date_to)) if value is not None]
            if others:
                raise ValueError(f"milestoning scheme '{self.name}' has a processing_datetime, a processing snapshot, which cannot be "
                                 f"combined with {', '.join(others)}")
            return "processing_snapshot"
        if has_processing:
            return "bitemporal" if has_range else "business_date_processing" if has_date else "processing_only"
        if has_range:
            return "business_date_range"
        if has_date:
            return "business_date"
        raise ValueError(f"milestoning scheme '{self.name}' has no columns: it is one of processing_only, business_date, "
                         f"business_date_processing, bitemporal, business_date_range or processing_snapshot")



class DataStore(ABC):
    def __init__(self, name: str):
        self.name = name
        self.schemas: list = []
        self.milestoning_schemes: list = []
        self.queries: list = []  # queries that classes are mapped to, which are not in a schema: each a TableAlias of a query

    @abstractmethod
    def namespace(self, schema_name: str) -> str:
        pass

    def milestoning_schemes_of(self, schema: 'Schema | None' = None) -> list:
        """The schemes a table of ``schema`` (or a query, which has none) can use: the schema's own, then the data store's
        that the schema has not got one of the same name for."""
        own = schema.milestoning_schemes if schema is not None else []
        return own + [each for each in self.milestoning_schemes if each.name not in {s.name for s in own}]

    def milestoning_scheme_named(self, name: str, schema: 'Schema | None' = None) -> 'MilestoningScheme | None':
        """The scheme of that name for a table of ``schema``: the schema's own before the data store's."""
        return next((each for each in self.milestoning_schemes_of(schema) if each.name == name), None)


class Database(DataStore):
    def __init__(self, name: str, location: str | None = None):
        super().__init__(name)
        self.location = location

    def namespace(self, schema_name: str) -> str:
        return schema_name


class DataCatalog(DataStore):
    def __init__(self, name: str):
        super().__init__(name)

    def namespace(self, schema_name: str) -> str:
        return f"{self.name}.{schema_name}"


class Schema:
    def __init__(self, name: str, datastore: DataStore | None = None):
        self.name = name
        self.datastore = datastore
        self.tables: list = []
        # the milestoning schemes of this schema's tables: one of a name that the data store has as well is the one its tables use
        self.milestoning_schemes: list = []
        if datastore is not None:
            datastore.schemas.append(self)


class Column(RelationalOperationElement):
    """A column of a relation. Its ``owner`` is the Relation it belongs to. A Table gives the columns it is
    made of their owner, so a column that is only in a table's list needs none."""
    table: 'Table | TableAlias | None'
    owner: 'Relation | None'

    def __init__(self, name: str, _type: str, owner: 'Relation | None' = None, primary_key: bool = False,
                 nullable: bool = True, description: str | None = None):
        self.table = None
        super().__init__()
        self.name = name
        self.type = _type
        if isinstance(owner, str):
            raise TypeError(f"A column is owned by a Relation, not by the name {owner!r}: give the table")
        self.owner = owner
        self.primary_key = primary_key
        self.nullable = nullable and not primary_key  # a primary key is never null
        self.description = description  # what the column is documented as, for the COMMENT of a view's column

    @property
    def owner_relation(self) -> 'Relation':
        """The relation the column belongs to. A column has none until the table it is listed in claims it, and one that
        never is cannot be read from, so asking for it then is an error."""
        if self.owner is None:
            raise ValueError(f"Column '{self.name}' has no owner: it is not a column of any relation, so there is "
                             "nothing to read it from")
        return self.owner

    @property
    def owner_name(self) -> str:
        """The name of the relation the column belongs to: how a query that reads it says which relation that is."""
        owner = self.owner_relation
        if not isinstance(owner, NamedRelation):
            raise TypeError(f"Column '{self.name}' belongs to {type(owner).__name__}, which has no name to read it by")
        return owner.qualified_name

    def qualified_name(self) -> str:
        assert self.table is not None, f"Column {self.name} has no table"
        return self.table.qualified_name


class ForeignKey:
    def __init__(self, column: Column, references: Column):
        self.column = column
        self.references = references


class TableAlias(NamedRelation):
    """A relation under a name where it is used, as ANSI SQL's ``<table reference>`` with its
    ``<correlation name>``: ``(query) AS relation1``, ``employee AS manager``. What reads its columns says which alias
    they belong to by the column's owner.

    An alias of a table has columns of its own, with the same names and types and the alias as their owner: that is what
    tells ``employee.manager_id`` from ``manager.id`` when one table is on both sides of a join. An alias of a query has
    the query's columns, which are expressions and have no owner to change."""
    relation: Relation

    def __init__(self, relation: Relation, name: str, columns: 'Sequence[Column | tuple[str, str]] | None' = None):
        """``columns`` are the columns of an alias of a query that something is mapped to, which has a type for each, as a table has,
        where the query's own are the expressions it shows."""
        if isinstance(relation, Table):
            super().__init__(name, [])
            self.columns = [Column(c.name, c.type, self, primary_key=c.primary_key, nullable=c.nullable)
                            for c in relation.columns]
            for column in self.columns:
                column.table = relation
        elif columns is not None:
            super().__init__(name, [])
            self.columns = [c if isinstance(c, Column) else Column(c[0], c[1]) for c in columns]
            for column in self.columns:
                column.owner = self
                column.table = self
        else:
            super().__init__(name, relation.columns)
        self.relation = relation
        # for a query that classes are mapped to: the SQL it was read from, the relations of the data store it reads, and how its
        # rows are milestoned: the scheme that is named, and the columns of the query that scheme makes
        self.sql: str | None = None
        self.reads: list[NamedRelation] = []
        self.milestoning_scheme: 'MilestoningScheme | None' = None
        self.milestoning_columns: 'MilestoningColumns | None' = None

    def column(self, name: str, type: str) -> 'Column':
        """The alias's own column of that name. A table in a finder lists only the columns the finder reads, so one that
        the alias has not got yet is made, owned by the alias."""
        for column in self.columns:
            if isinstance(column, Column) and column.name == name:
                return column
        column = Column(name, type, self)
        column.table = self.relation if isinstance(self.relation, Table) else self
        self.columns = [*self.columns, column]
        return column


def query_of(relation: 'Relation | None') -> 'TableAlias | None':
    """The relation as a query that a class is mapped to, or nothing if it is not one: a table, or an alias of one, is not. A query is an alias of a query
    expression: a SELECT, or the UNION ALL of the SELECTs of the sets of a class."""
    return relation if isinstance(relation, TableAlias) and isinstance(relation.relation, QueryExpression) else None


def tables_read_by(relation: 'Relation | None') -> 'list[Table]':
    """The tables a query that a class is mapped to reads, through the queries it reads; none for a table."""
    alias = query_of(relation)
    if alias is None:
        return []
    found: list[Table] = []
    for read in alias.reads:
        for table in [read] if isinstance(read, Table) else tables_read_by(read):
            if not any(table is t for t in found):
                found.append(table)
    return found


def stores_of(relation: 'Relation | None') -> list[str]:
    """The names of the data stores a relation reads, in the order they are first met: a table's schema's, the store of what a table alias is an alias of, and
    the stores of the tables a query reads. A table that is in no schema of a data store (one made by hand) names none."""
    found: list[str] = []
    candidates: list = []
    if isinstance(relation, Table):
        candidates = [relation]
    elif isinstance(relation, TableAlias):
        candidates = [relation.relation] if isinstance(relation.relation, Table) else tables_read_by(relation)
    for table in candidates:
        name = table.schema.datastore.name if table.schema is not None and table.schema.datastore is not None else None
        if name is not None and name not in found:
            found.append(name)
    return found


def schema_of(relation: 'Relation | None') -> 'Schema | None':
    """The schema of a table, and of a query the schema of the first table it reads: where its data store is."""
    if isinstance(relation, Table):
        return relation.schema
    return next((t.schema for t in tables_read_by(relation) if t.schema is not None), None)


class Table(NamedRelation):
    columns: Sequence[Column]  # pyright: ignore[reportIncompatibleVariableOverride]
    # (a table's columns are Columns: narrower than a relation's elements, never assigned from outside)
    schema: 'Schema | None'
    foreign_keys: 'list[ForeignKey]'

    def __init__(self, name: str, columns: 'Sequence[Column | tuple[str, str]]' = (), schema: 'Schema | None' = None,
                 primary_key: 'Sequence[str | Column]' = ()):
        """A table of its columns, each a Column or a ``(name, type)``, and the columns that are its primary key, by name
        or as the Column: ``Table("accounts", [("ID", "INT"), ("NAME", "VARCHAR")], primary_key=["ID"])``. A column that
        is not nullable is a Column, or is added with ``add_column``."""
        self._columns_by_name: dict[str, Column] = {}
        self._own_columns: list[Column] = []
        super().__init__(name, self._own_columns)  # the list is the table's own: add_column adds to it
        self.schema = schema
        self.foreign_keys: list[ForeignKey] = []
        # for a table no class is mapped to but a join passes through: how its rows are milestoned
        self.milestoning_scheme: 'MilestoningScheme | None' = None
        for column in columns:
            self._add(column if isinstance(column, Column) else Column(column[0], column[1]))
        for key in primary_key:
            name_of_key = key if isinstance(key, str) else key.name
            column = self._columns_by_name.get(name_of_key)
            if column is None or (isinstance(key, Column) and column is not key):
                raise ValueError(f"Primary key column '{name_of_key}' is not a column of table '{name}'")
            column.primary_key = True
            column.nullable = False  # a primary key is never null
        if schema is not None:
            schema.tables.append(self)

    @property
    def primary_key(self) -> list[Column]:
        """The columns that are the table's primary key."""
        return [column for column in self._own_columns if column.primary_key]

    def _add(self, column: Column) -> Column:
        if column.name in self._columns_by_name:
            raise ValueError(f"Duplicate column name '{column.name}' in table '{self.name}'")
        self._columns_by_name[column.name] = column
        column.table = self
        column.owner = self  # a table's own columns belong to it
        self._own_columns.append(column)
        return column

    def add_column(self, name: str, type: str, primary_key: bool = False, nullable: bool = True) -> Column:
        """Add a column of this table, which owns it: ``table.add_column("ID", "INT", primary_key=True)``. It is returned."""
        return self._add(Column(name, type, primary_key=primary_key, nullable=nullable))

    @property
    def qualified_name(self) -> str:
        if self.schema is None:
            return self.name
        if self.schema.datastore is None:
            return f"{self.schema.name}.{self.name}"
        return f"{self.schema.datastore.namespace(self.schema.name)}.{self.name}"


class JoinKind(Enum):
    """ANSI SQL's join types: ``INNER``, and the outer joins ``LEFT``, ``RIGHT`` and ``FULL``."""
    INNER = 'inner'
    LEFT = 'left'
    RIGHT = 'right'
    FULL = 'full'


def same_relation(a: 'Relation | None', b: 'Relation | None') -> bool:
    """Whether two relations are the same one: the same object, or tables or aliases that go by the same name."""
    if a is b:
        return True
    return isinstance(a, NamedRelation) and isinstance(b, NamedRelation) and a.qualified_name == b.qualified_name


def _alias_of_itself(relation: 'Relation', name: str) -> 'TableAlias':
    """``relation`` under ``name``, for the far side of a join of it to itself. A query has columns of its own there, so that the two sides can be
    told apart, and is read as the query it is, not as an alias of an alias."""
    query = query_of(relation)
    if query is None:
        return TableAlias(relation, name)
    if query.milestoning_columns is not None:
        raise ValueError(f"{query.name} is milestoned and joined to itself: a milestoned query cannot be associated with itself yet")
    columns = [Column(c.name, c.type, primary_key=c.primary_key, nullable=c.nullable) for c in query.columns if isinstance(c, Column)]
    alias = TableAlias(query.relation, name, columns)
    alias.sql, alias.reads = query.sql, query.reads
    return alias


class JoinOperation:
    """A relation joined on a condition, as ANSI SQL's ``<join type> JOIN <table reference> ON
    <search condition>``: its ``target``, the kind of join and the condition ``operation``.

    Every column in the condition is owned by a relation, and that says which side of the join it is on: a column of the
    ``target`` belongs to the target and any other to what is joined from. When one table is both, the target is a
    TableAlias of it (``TableAlias(employee, "manager")``) and the condition uses that alias's columns."""

    def __init__(self, name: str, target: Relation, operation: RelationalOperationElement, kind: JoinKind,
                 _filter: RelationalOperationElement | None = None):
        self.name = name
        self.target = target
        self.operation = operation
        self.kind = kind
        self.filter = _filter
        self.filter_kwargs: dict = {}
        self.filter_column_map: dict = {}
        for column in self.columns():
            column.owner_relation  # a column that belongs to no relation can't say which side it is on

    @staticmethod
    def on_keys(name: str, table: 'Table', source: 'Column', target: 'Column', kind: JoinKind) -> 'JoinOperation':
        """``table`` joined where its ``target`` column equals the ``source`` column of what is joined from. When that is
        the same table, the target is an alias of it named ``name``, so the two sides can be told apart."""
        if same_relation(source.owner_relation, table):
            alias = _alias_of_itself(table, name or table.name + '_joined')
            return JoinOperation(name, alias, ComparisonOperation(source, ComparisonOperator.EQUAL,
                                                                  alias.column(target.name, target.type)), kind)
        return JoinOperation(name, table, ComparisonOperation(source, ComparisonOperator.EQUAL, target), kind)

    @property
    def table(self) -> 'Table | TableAlias':
        """The table that is joined: the target, or what the target is an alias of; a query that is joined is itself."""
        target = self.target
        if isinstance(target, TableAlias) and isinstance(target.relation, Table):
            target = target.relation
        assert isinstance(target, (Table, TableAlias)), f"Not a table: {target!r}"
        return target

    def columns(self) -> 'list[Column]':
        """The columns the condition reads."""
        found: list[Column] = []

        def walk(op) -> None:
            if isinstance(op, Column):
                found.append(op)
            elif isinstance(op, BinaryOperation):
                walk(op.left)
                walk(op.right)
            elif isinstance(op, (UnaryOperation, Alias)):
                walk(op.element)
        walk(self.operation)
        return found

    def is_target(self, column: 'Column') -> bool:
        """Whether the column is on the joined side."""
        return same_relation(column.owner_relation, self.target)

    def keys(self) -> 'tuple[Column, Column]':
        """The (source, target) columns of a join that is one column equal to another: what a step that only asks if a row
        exists reads. Any other condition has no such pair."""
        op = self.operation
        if isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.EQUAL \
                and isinstance(op.left, Column) and isinstance(op.right, Column) \
                and self.is_target(op.left) != self.is_target(op.right):
            return (op.right, op.left) if self.is_target(op.left) else (op.left, op.right)
        raise ValueError(f"Join '{self.name}' is not one column equal to another: it has no key to read")


def relation_key(relation: Any) -> Any:
    """A relation as a step says it: by its name, as ``same_relation`` says tables and aliases are the same, and any other relation only by itself."""
    return ("named", relation.qualified_name) if isinstance(relation, NamedRelation) else ("other", id(relation))


def _step_in_condition(step: 'JoinTreeNodeOperation | None', own: 'JoinTreeNodeOperation | None') -> Any:
    """The step that a condition of ``own`` reads a column through: ``own`` itself, a step below it by the steps from it down (its own key would
    be the key of ``own`` again), or any other step by its key."""
    if step is None:
        return None
    if step is own:
        return 'own'
    if own is not None:
        path = []
        for above in step.ancestors(include_self=True):
            if above is own:
                return ('below', tuple(reversed(path)))
            path.append(above.local_key())
    return step.key()


def structure_key(value: Any, own: 'JoinTreeNodeOperation | None' = None, depth: int = 0) -> Any:
    """What a condition says, apart from the objects that say it, so that two conditions that say the same have the same key: the same operations
    over the same columns of the same relations and the same values. A column read through ``own``, the step the condition is of, is "own"
    whichever copy of the step it was written on; a column read through another step is read through that step, by its key."""
    if isinstance(value, ColumnWithJoin):
        step = value.parent
        return ('column', value.column.name, relation_key(value.column.owner_relation),
                _step_in_condition(step, own), structure_key(value.embedded, own, depth + 1))
    if isinstance(value, Column):
        return ('column', value.name, value.type, relation_key(value.owner_relation))
    if isinstance(value, Enum):
        return (type(value).__name__, value.name)
    if value is None or isinstance(value, (str, int, float, bool, bytes, datetime.date, datetime.datetime, decimal.Decimal)):
        return (type(value).__name__, value)
    if isinstance(value, (list, tuple)):
        return tuple(structure_key(each, own, depth + 1) for each in value)
    if isinstance(value, RelationalOperationElement) and depth < 16:
        return (type(value).__name__, tuple(sorted((name, structure_key(each, own, depth + 1)) for name, each in vars(value).items())))
    return ('only itself', id(value))  # a relation, a query, anything deeper: only itself is equal to itself


class JoinTreeNodeOperation:
    """Wraps a JoinOperation and links it to its parent node in the join tree.

    Enables multi-hop traversal (e.g. Employee.manager.reports) by ensuring
    intermediate joins are emitted before the joins that depend on them.
    """
    def __init__(self, join: JoinOperation, parent: 'JoinTreeNodeOperation | None' = None, many: bool = False,
                 optional: bool = False, business_date: 'datetime.date | None' = None,
                 processing_datetime: 'datetime.datetime | datetime.date | None' = None):
        self.join = join
        self.parent = parent
        # The dates this step was given for the milestoned table it reaches, if any. They are the ones it uses, and the
        # ones every step below it uses unless it is given its own; a step with none uses those of the step above it,
        # and at the top the query's.
        self.business_date = business_date
        self.processing_datetime = processing_datetime
        # True when the property this step follows is to-many, so a value read through it repeats the row. As in
        # Pure, that is the multiplicity of the property, not something the join itself says.
        self.many = many
        # True when the property this step follows can be missing (its lower bound is 0)
        self.optional = optional

    def key(self) -> Any:
        """What this step is, apart from the objects that make it: the step above and what ``local_key`` says of this one. Steps with the same key
        are one step, as two uses of a property in Legend are one join when the joins have the same name. It is worked out when asked, because a
        filter is set on the join of a step after the step is made."""
        return (None if self.parent is None else self.parent.key(), self.local_key())

    def local_key(self) -> Any:
        """What this step is apart from the step above it: the join it makes (its name, kind, relation, condition and filter), the values it was
        given to filter by, whether it is to-many or optional, and its dates."""
        join = self.join
        try:
            values = tuple(sorted((name, type(value).__name__, value) for name, value in join.filter_kwargs.items()))
            hash(values)
        except TypeError:
            return ('only itself', id(self))  # values that cannot be compared
        return (join.name, join.kind, relation_key(join.target), structure_key(join.operation), structure_key(join.filter, self), values,
                self.many, self.optional, self.business_date, self.processing_datetime)

    def __eq__(self, other: object) -> bool:
        return self is other or (isinstance(other, JoinTreeNodeOperation) and self.key() == other.key())

    def __hash__(self) -> int:
        return hash(self.key())

    def ancestors(self, include_self: bool = False) -> Iterator[JoinTreeNodeOperation]:
        """The steps this one is reached through, nearest first and ending at the step read from the root: this step first when ``include_self``."""
        step: JoinTreeNodeOperation | None = self if include_self else self.parent
        while step is not None:
            yield step
            step = step.parent


class ColumnWithJoin(RelationalOperationElement):
    def __init__(self, column: Column, join: 'JoinTreeNodeOperation | None', embedded: 'ColumnWithJoin | None' = None,
                 optional: bool = False):
        super().__init__()
        self.column = column
        self.parent = join
        self.embedded = embedded
        self._optional = optional

    @property
    def optional(self) -> bool:
        """Whether the value can be missing: its property is optional, or a navigation on the way to it is."""
        node = self.parent
        while node is not None:
            if node.optional:
                return True
            node = node.parent
        return self._optional


class SortDirection(Enum):
    ASC = 1
    DESC = 2


class SortOperation(RelationalOperationElement):
    def __init__(self, column: RelationalOperationElement, direction: SortDirection, nulls_first: bool | None = None):
        super().__init__()
        self.column = column
        self.direction = direction
        self.nulls_first = (direction == SortDirection.ASC) if nulls_first is None else nulls_first


class CountAllOperation(RelationalOperationElement, Aliasable, Sortable, Orderable[int]):
    """Represents COUNT(*) — counts all rows without reference to a specific column."""
    def __init__(self, table: str):
        super().__init__()
        self.table = table


class Alias(RelationalOperationElement, Sortable):
    def __init__(self, element: RelationalOperationElement, name: str, description: str | None = None):
        super().__init__()
        self.element = element
        self.name = name
        self.description = description

    def alias(self, name: str, description: str | None = None) -> 'Alias':
        """The same column under another name, which keeps its description unless it is given another."""
        return Alias(self.element, name, self.description if description is None else description)


class ExistsOperation(Operation, Condition):
    """Returned by RelatedFinder.exists(). Backend translates this to a join-presence check."""

    def __init__(self, node):
        super().__init__()
        self.node = node


class NotExistsOperation(Operation, Condition):
    """Returned by RelatedFinder.not_exists(). Backend translates this to a join-absence check."""

    def __init__(self, node):
        super().__init__()
        self.node = node


class RelationExistsOperation(Operation, Condition):
    """There is a row of ``relation`` for which ``condition`` holds: ANSI SQL's ``EXISTS (SELECT 1 FROM <relation> WHERE
    <condition>)``. The condition reads the columns of the relation and of the row it is asked of (a correlated subquery). It is a
    condition like any other, so it is combined with ``&`` and ``|`` and negated with ``~``, in a
    ``filter``. (An ExistsOperation asks if a property of the class has a value.)"""
    relation: Relation
    condition: RelationalOperationElement

    def __init__(self, relation: Relation, condition: RelationalOperationElement):
        super().__init__()
        self.relation = relation
        self.condition = condition


class QueryExpression(Relation):
    """What ANSI SQL calls a ``<query expression>``: a query that returns rows and can be used where a table is, as a
    view's definition or a derived table in a FROM clause. It is a QuerySpecification, a single SELECT, or a
    UnionOperation of two.

    It is a relation: its columns are what it shows. It has no name of its own: a
    TableAlias gives it one where it is used.

    It has no ORDER BY or row limit: a table is a set of rows with no order. An OrderedQuerySpecification adds those."""


class QuerySpecification(QueryExpression, RelationalOperationElement):
    """A single SELECT over a root table, as ANSI SQL's ``<query specification>`` with its ``<table expression>``: what to
    show, which rows qualify, how they are grouped, which groups qualify (HAVING) and whether duplicates are removed
    (DISTINCT). It is the part of a SELECT that ANSI SQL also allows in a view definition, so it has no ORDER BY or
    row limit; an OrderedQuerySpecification, which is run rather than stored, sets them.

    It is also an expression: a SELECT of one column, in brackets, is a value (a scalar subquery), as in ``(SELECT SUM(x) FROM ...) > 4``.
    A UnionOperation is not: a scalar subquery is a single SELECT.
    """

    def __init__(self, columns: Sequence[RelationalOperationElement], filter: Condition,
                 group_by: list | None = None, table: 'Relation | None' = None, distinct: bool = False,
                 having: Condition | None = None, joins: 'Sequence[JoinOperation] | None' = None):
        Relation.__init__(self, columns)  # not super(): a View is also a NamedRelation
        self.filter = filter
        # Relations joined to the table: each is always joined, in this order.
        # (The joins a navigation through a property needs are not these: they are worked out from the columns the query reads.)
        self.joins: list[JoinOperation] = list(joins or [])
        self.group_by = group_by or []
        self.table = table
        self.distinct = distinct
        self.having = having
        # ON-clause conditions this query adds to its joins (milestoning, kwargs filters), keyed by node.
        # Join objects are shared between queries, so per-query conditions live here and not on the join.
        self.join_filters: dict[JoinTreeNodeOperation, Condition] = {}
        # Steps the query only asks the existence of, each as the query that stands for its table, keyed by node:
        # the query joins to that instead of to the table, so a parent is not repeated for each row that matches.
        self.sub_selects: dict[JoinTreeNodeOperation, 'OrderedQuerySpecification'] = {}
        # The dates the rows are read as of, and what they add to ``filter`` (which is what was asked of the rows): written with it.
        self.as_of: 'AsOf | None' = None

    def expressions(self) -> list[RelationalOperationElement]:
        """Every expression of the query, in the order they are rendered."""
        return [*self.columns, *self.group_by, self.filter, *self._as_of_expressions()]

    def _as_of_expressions(self) -> list[RelationalOperationElement]:
        return [] if self.as_of is None or self.as_of.filter is None else [self.as_of.filter]


class OrderedQuerySpecification(QuerySpecification):
    """A query specification that is run: it adds the ordering, row limit and offset applied to its result.

    ANSI SQL calls this a ``<cursor specification>``: a ``<query expression>`` with an ``<order by clause>``, which is not
    part of a ``<query expression>`` and so cannot be in a view definition. (SQL:2008 added the offset and fetch
    first clauses to the same place.)"""

    def __init__(self, columns: Sequence[RelationalOperationElement], filter: Condition,
                 order_by: list[SortOperation] | None = None, group_by: list | None = None,
                 limit: int | None = None, table: 'Relation | None' = None, distinct: bool = False,
                 offset: int | None = None, having: Condition | None = None):
        super().__init__(columns, filter, group_by, table, distinct, having)
        self.order_by = order_by or []
        self.limit = limit
        self.offset = offset

    def expressions(self) -> list[RelationalOperationElement]:
        return [*self.columns, *self.group_by, *self.order_by, self.filter, *self._as_of_expressions()]


class UnionOperation(QueryExpression):
    """Two query expressions whose rows are put together: ``left UNION right`` (the distinct rows), or ``UNION ALL``
    with ``all``. ANSI SQL's ``<query expression body>`` with a set operator, as ``concatenate`` makes. The two have
    the same number of columns, and the result's columns are the left one's. Either side can be a union itself.

    As a query expression it has no ORDER BY or row limit; a query that reads from it, through a TableAlias, has."""

    def __init__(self, left: QueryExpression, right: QueryExpression, all: bool = False):
        if len(left.columns) != len(right.columns):
            raise ValueError(f"A union is of queries with the same columns: {len(left.columns)} and "
                             f"{len(right.columns)} columns")
        super().__init__(left.columns)  # the columns of the left side name the result's columns
        self.left = left
        self.right = right
        self.all = all


class UntypedFunctionOperation(ScalarFunctionOperation, Comparable, Aggregates['UntypedAggregateOperation']):
    """A scalar function whose result type is not known here, so it is compared with any value."""


# the aggregate that gives an expression's own type (the type of its sum, minimum and maximum), for the types that are not a number or an interval: an
# aggregate of a type is of itself, which its own body cannot say
DateAggregateOperation._value_aggregate = DateAggregateOperation
DateTimeAggregateOperation._value_aggregate = DateTimeAggregateOperation
StringAggregateOperation._value_aggregate = StringAggregateOperation
KIND_AGGREGATES[IntervalKind] = IntervalAggregateOperation
