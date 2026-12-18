import datetime
from typing import TYPE_CHECKING, Callable, Generic, TypeVar, cast

from datafinder import Attribute
import decimal

from model.iso_dates import parse_date, parse_datetime
from model.relational import DateFunctions, DateTimeFunctions, N, NumericFunctions, StringFunctions, VectorFunctions
from model.relational import DecimalFunctionOperation, DoubleFunctionOperation, IntegerFunctionOperation, StringFunctionOperation

from model.relational import Condition, LogicalOperation, NotOperation, Relation, Equatable, Orderable, RelationalOperationElement, _sample, _percentile_operation, _quantile_operation, escape_like, Arithmetic, ConcatOperation, ComparisonOperation, concat, StringConstantOperation, Operation, ComparisonOperator, \
    DoubleConstantOperation, IntegerConstantOperation, DateConstantOperation, DateTimeConstantOperation, \
    BooleanConstantOperation, DecimalConstantOperation, AggregateOperator, DateAggregateOperation, DateTimeAggregateOperation, IntervalAggregateOperation, \
    AggregateOperation, DecimalAggregateOperation, DoubleAggregateOperation, IntegerAggregateOperation, StringAggregateOperation, ColumnWithJoin, \
    ScalarFunction, ScalarFunctionOperation, DatePart, DateExtractOperation, DateTruncOperation, DateArithmeticOperation, DateDiffOperation


A = TypeVar("A", bound=AggregateOperation)


class _MinMax(Generic[A]):
    """The smallest and largest value of a group, for a column that can be ordered but not summed. They are of the
    column's type: the minimum of a date is a date."""

    if TYPE_CHECKING:  # provided by the class this is mixed into
        _aggregate_type: Callable[..., A]

        def _column_with_join(self) -> ColumnWithJoin: ...

        def display_name(self) -> str: ...

    def min(self) -> A:
        """Return the smallest value in the group."""
        return self._aggregate_type(self._column_with_join(), AggregateOperator.MIN, 'Min ' + self.display_name())

    def max(self) -> A:
        """Return the largest value in the group."""
        return self._aggregate_type(self._column_with_join(), AggregateOperator.MAX, 'Max ' + self.display_name())


def _temporal_constant(value: datetime.datetime | datetime.date):
    """A datetime is a timestamp literal; a plain date is a date literal."""
    if isinstance(value, datetime.datetime):  # before date: datetime is a subclass of date
        return DateTimeConstantOperation(value)
    return DateConstantOperation(value)


class StringAttribute(_MinMax[StringAggregateOperation], StringFunctions, Attribute, Equatable[str]):
    _value_kind = "text"
    """A string attribute supporting scalar functions and filter operations.

    Scalar functions return a ``ScalarFunctionOperation`` that can be passed as
    a column in ``find_all()``.  Filter operations return a ``ComparisonOperation``
    for use as the ``where`` argument.

    Slicing and ``*`` mirror Python ``str`` semantics::

        finder.name()[:5]    # first 5 characters
        finder.name()[-3:]   # last 3 characters
        finder.name()[::-1]  # reversed
        finder.name()[2:7]   # characters at index 2–6 (0-based, exclusive stop)
        finder.name() * 3    # repeated 3 times
    """

    _aggregate_type = StringAggregateOperation

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a string attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def __add__(self, other) -> ConcatOperation:
        """Join text: ``first_name() + " " + last_name()``. A NULL part makes the whole NULL."""
        return concat(self, other)

    def join(self, separator: str = "", order_by: list | None = None) -> StringAggregateOperation:
        """Join the values of a group into one text with ``separator`` between them. ``order_by`` is the order they
        are joined in (``[f.name().ascending()]``); without it the order is not defined. Missing values are skipped."""
        return StringAggregateOperation(self._column_with_join(), AggregateOperator.STRING_AGG,
                                  'Join ' + self.display_name(), separator=separator, order_by=order_by)

    def __radd__(self, other) -> ConcatOperation:
        return concat(other, self)

    def _to_constant(self, value):
        return StringConstantOperation(value)

    def _coalesce_type(self) -> Callable[..., ScalarFunctionOperation]:
        return StringFunctionOperation

    def matches(self, pattern: str) -> ComparisonOperation:
        """Return a regular expression match: the text has a match for ``pattern`` anywhere in it, as Python's ``re.search``.
        ``contains``, ``starts_with`` and ``ends_with`` match their text literally; negate any of them with ``~``."""
        return ComparisonOperation(self._column_with_join(), ComparisonOperator.MATCHES, StringConstantOperation(pattern))

    def contains(self, value: str) -> ComparisonOperation:
        """Return a substring match comparison."""
        return ComparisonOperation(self._column_with_join(), ComparisonOperator.LIKE, StringConstantOperation(f"%{escape_like(value)}%"))

    def starts_with(self, prefix: str) -> ComparisonOperation:
        """Return a prefix match comparison."""
        return ComparisonOperation(self._column_with_join(), ComparisonOperator.LIKE, StringConstantOperation(f"{escape_like(prefix)}%"))

    def ends_with(self, suffix: str) -> Condition:
        """Return a suffix match comparison."""
        return ComparisonOperation(self._column_with_join(), ComparisonOperator.LIKE, StringConstantOperation(f"%{escape_like(suffix)}"))

class NumericAttribute(NumericFunctions[N], Attribute, Generic[N, A]):
    """A numeric attribute supporting aggregate and scalar functions.

    Aggregate functions return an ``AggregateOperation`` for use with
    ``group_by()``; scalar functions return a ``ScalarFunctionOperation``
    that can be passed as a column in ``find_all()``.

    Scalar operations mirror Python's ``math`` module and built-in operators::

        price.abs()        # abs(price)
        price.ceil()       # math.ceil(price)
        price.floor()      # math.floor(price)
        price.sqrt()       # math.sqrt(price)
        price.mod(n)       # price % n  (or price % n)
        price.power(n)     # price ** n (or price ** n)
        price.round()      # round(price)
        price.round(d)     # round(price, d)
    """

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a numeric attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    if TYPE_CHECKING:  # the aggregate of this type, set by each numeric type
        _aggregate_type: Callable[..., A]

    def _coalesce_type(self) -> Callable[..., ScalarFunctionOperation]:
        return self._number_type

    def sum(self) -> A:
        """Return the sum of all values in the group."""
        return self._aggregate_type(self._column_with_join(), AggregateOperator.SUM, 'Sum ' + self.display_name())

    def min(self) -> A:
        """Return the minimum value in the group."""
        return self._aggregate_type(self._column_with_join(), AggregateOperator.MIN, 'Min ' + self.display_name())

    def max(self) -> A:
        """Return the maximum value in the group."""
        return self._aggregate_type(self._column_with_join(), AggregateOperator.MAX, 'Max ' + self.display_name())

    def average(self) -> DoubleAggregateOperation:
        """Return the mean of all values in the group."""
        return DoubleAggregateOperation(self._column_with_join(), AggregateOperator.AVERAGE, 'Average ' + self.display_name())

    def std(self, ddof: int = 1) -> DoubleAggregateOperation:
        """Return the standard deviation of the values in the group; ``ddof=1`` (the default) is the sample standard
        deviation and ``ddof=0`` the population one, as in ``Series.std``."""
        operator = AggregateOperator.STDDEV_SAMP if _sample(ddof) else AggregateOperator.STDDEV_POP
        return DoubleAggregateOperation(self._column_with_join(), operator, 'Std ' + self.display_name())

    def var(self, ddof: int = 1) -> DoubleAggregateOperation:
        """Return the variance of the values in the group; ``ddof=1`` (the default) is the sample variance and
        ``ddof=0`` the population one, as in ``Series.var``."""
        operator = AggregateOperator.VAR_SAMP if _sample(ddof) else AggregateOperator.VAR_POP
        return DoubleAggregateOperation(self._column_with_join(), operator, 'Var ' + self.display_name())

    def quantile(self, p: float, method: str = "linear") -> A | DoubleAggregateOperation:
        """Return ``percentile`` as numpy and pandas name it, with ``method`` as numpy does: ``"linear"`` (the default) interpolates between
        the two values either side of ``p``, so it is a double, and ``"inverted_cdf"`` is the nearest value that is there, of the type of the
        attribute. ``quantile(0.5)`` is the median."""
        return _quantile_operation(self._column_with_join(), p, method, 'Quantile ' + self.display_name(), self._aggregate_type)

    def percentile(self, p: float, ascending: bool = True, continuous: bool = True) -> A | DoubleAggregateOperation:
        """Return the value that the fraction ``p`` (between 0 and 1) of the group falls below: ``percentile(0.5)`` is the median. It
        interpolates between the neighbouring values, so it is a double, unless ``continuous=False``, which gives the nearest value that
        is there, of the type of the attribute. ``ascending=False`` reads the group from the largest value."""
        return _percentile_operation(self._column_with_join(), p, ascending, continuous, 'Percentile ' + self.display_name(),
                                     self._aggregate_type)



class DoubleAttribute(NumericAttribute[DoubleFunctionOperation, DoubleAggregateOperation], Arithmetic[float], Orderable[float]):
    """A floating-point attribute."""

    _number_type = DoubleFunctionOperation
    _aggregate_type = DoubleAggregateOperation
    _number_kind = float

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a floating-point attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return DoubleConstantOperation(value)


FloatAttribute = DoubleAttribute



class DecimalAttribute(NumericAttribute[DecimalFunctionOperation, DecimalAggregateOperation], Arithmetic[decimal.Decimal],
                       Orderable[decimal.Decimal]):
    """A decimal attribute."""

    _number_type = DecimalFunctionOperation
    _aggregate_type = DecimalAggregateOperation
    _number_kind = decimal.Decimal

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a decimal attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return DecimalConstantOperation(value)


class BooleanAttribute(Attribute, Equatable[bool], Condition):
    _value_kind = "boolean"
    """A boolean attribute: a column, and so a condition as it stands. As a condition it is ``.is_true()``, which ``as_condition`` makes of it
    where a filter is taken in. ``~`` negates it, as it does any condition."""

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a boolean attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return BooleanConstantOperation(value)

    def is_true(self) -> ComparisonOperation:
        """Return a comparison that matches true values."""
        return ComparisonOperation(self._column_with_join(),ComparisonOperator.EQUAL, BooleanConstantOperation(True))

    def is_false(self) -> ComparisonOperation:
        """Return a comparison that matches false values."""
        return ComparisonOperation(self._column_with_join(),ComparisonOperator.EQUAL, BooleanConstantOperation(False))


def as_condition(condition: Condition) -> Condition:
    """The operation a condition is, taken in where a filter, a ``having``, a join or an ``exists`` is given it: a boolean attribute on
    its own is ``.is_true()``, also as a side of an ``&``, ``|`` or ``~``, so nothing after this needs to know that an attribute can be one."""
    return cast(Condition, _as_operation(condition))


def _as_operation(element: RelationalOperationElement) -> RelationalOperationElement:
    if isinstance(element, BooleanAttribute):
        return element.is_true()
    if isinstance(element, LogicalOperation):
        left, right = _as_operation(element.left), _as_operation(element.right)
        return element if left is element.left and right is element.right else LogicalOperation(left, element.operator, right)
    if isinstance(element, NotOperation):
        inner = _as_operation(element.element)
        return element if inner is element.element else NotOperation(inner)
    return element


class IntegerAttribute(NumericAttribute[IntegerFunctionOperation, IntegerAggregateOperation], Arithmetic[int], Orderable[int]):
    """An integer attribute."""

    _number_type = IntegerFunctionOperation
    _aggregate_type = IntegerAggregateOperation
    _number_kind = int

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create an integer attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return IntegerConstantOperation(value)


class DateAttribute(_MinMax[DateAggregateOperation], DateFunctions, Attribute, Orderable[datetime.date]):
    """A date attribute (YYYY-MM-DD) supporting extract, arithmetic, and diff operations.

    Extract methods mirror ``datetime.date`` attributes::

        trade_date.year()   # d.year
        trade_date.month()  # d.month
        trade_date.day()    # d.day
        trade_date.week_of_year()   # d.isocalendar().week
        trade_date.quarter()  # (d.month - 1) // 3 + 1

    Arithmetic methods mirror ``datetime.timedelta`` addition/subtraction::

        trade_date.add_days(n)       # d + timedelta(days=n)
        trade_date.subtract_days(n)  # d - timedelta(days=n)

    Diff methods return the integer difference between the column value and ``other``::

        trade_date.diff_days(other)   # (other - d).days
    """

    _value_kind = "date or datetime"

    _aggregate_type = DateAggregateOperation

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a date attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return DateConstantOperation(value)

    def _from_text(self, text):
        """A date written as text, ``YYYY-MM-DD``, is the date."""
        return parse_date(text)


class DateTimeAttribute(_MinMax[DateTimeAggregateOperation], DateTimeFunctions, Attribute, Orderable[datetime.datetime | datetime.date]):
    """A datetime attribute (YYYY-MM-DD HH:MM:SS) supporting extract, arithmetic, and diff operations.

    Extends the capabilities of ``DateAttribute`` with hour, minute, and second
    granularity. Extract methods mirror ``datetime.datetime`` attributes::

        ts.year()    # dt.year
        ts.month()   # dt.month
        ts.hour()    # dt.hour
        ts.minute()  # dt.minute
        ts.second()  # dt.second

    Arithmetic and diff methods work the same as ``DateAttribute`` but also
    support hours, minutes, and seconds::

        ts.add_hours(n)       # dt + timedelta(hours=n)
        ts.subtract_hours(n)  # dt - timedelta(hours=n)
        ts.diff_seconds(other)
    """

    _value_kind = "date or datetime"

    _aggregate_type = DateTimeAggregateOperation

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a datetime attribute."""
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)

    def _to_constant(self, value):
        return _temporal_constant(value)

    def _from_text(self, text):
        """A datetime written as text, ``YYYY-MM-DD HH:MM:SS``, is the datetime, and a date, ``YYYY-MM-DD``, is the datetime at midnight."""
        return parse_datetime(text)

    def _constants(self, values):
        """A date in a list to test a datetime against is the datetime at midnight: engines do not compare a timestamp with a date in a list alike (Spark reads it as text)."""
        return super()._constants([datetime.datetime(v.year, v.month, v.day) if type(v) is datetime.date else v for v in values])


class IntervalAttribute(_MinMax[IntervalAggregateOperation], Attribute, Orderable[datetime.timedelta]):
    """A column that holds a length of time, as the difference of two datetimes is: compared with a ``timedelta`` and ordered,
    and its smallest and largest are intervals."""

    _value_kind = "duration"

    _aggregate_type = IntervalAggregateOperation

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)


class VectorAttribute(VectorFunctions, Attribute):
    """A vector attribute: a column of embeddings, with a fixed number of numbers (``VECTOR(1536)``). It has no equality or order of its own; it is
    compared with a vector by its distance, which is a number of the query::

        company.embedding().cosine_distance(query)   # numpy: 1 - a @ b / (norm(a) * norm(b))
        company.embedding().l2_distance(query)       # numpy: norm(a - b)
        company.embedding().inner_product(query)     # numpy: a @ b
    """

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        super().__init__(display_name, column_name, column_db_type, owner, parent, embedded, nullable, optional, description)
        size = column_db_type[column_db_type.find("(") + 1:column_db_type.find(")")] if "(" in column_db_type else ""
        self._dimension = int(size) if size.isdigit() else None

    def dimension(self) -> int | None:
        """The number of numbers in each vector of the column, or None if the column's type does not say."""
        return self._dimension


def typed_attribute(name: str, db_type: str, owner: Relation) -> Attribute:
    """The attribute for a column of the database type ``db_type``, of the class that compares, does arithmetic and
    aggregates as that type does: an ``INT`` is an IntegerAttribute, a ``VARCHAR`` a StringAttribute. Its display name
    is the column's."""
    kind = db_type.upper().split("(")[0].strip()
    if kind in ("INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT"):
        factory = IntegerAttribute
    elif kind in ("DOUBLE", "FLOAT", "REAL"):
        factory = DoubleAttribute
    elif kind in ("DECIMAL", "NUMERIC"):
        factory = DecimalAttribute
    elif kind == "DATE":
        factory = DateAttribute
    elif kind.startswith("TIMESTAMP") or kind == "DATETIME":
        factory = DateTimeAttribute
    elif kind in ("BOOLEAN", "BOOL"):
        factory = BooleanAttribute
    elif kind == "INTERVAL":
        factory = IntervalAttribute
    elif kind == "VECTOR":
        factory = VectorAttribute
    else:
        factory = StringAttribute
    return factory(name, name, db_type, owner)
