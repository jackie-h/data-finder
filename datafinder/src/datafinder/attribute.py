import copy
from typing import Any, Callable

from model.relational import Aliasable, Column, Condition, Relation, RelationalOperationElement, \
    ColumnWithJoin, _nulls_first, ScalarFunction, ScalarFunctionOperation, UntypedFunctionOperation, SortOperation, SortDirection, IntegerAggregateOperation, AggregateOperator, IsNullOperation, IsNotNullOperation, \
    WindowFunction, WindowFunctionOperation, WindowSpecification


class Attribute(RelationalOperationElement, Aliasable):
    """Base wrapper for a table column exposed through the finder API."""

    __display_name: str
    __column: Column
    __owner: 'Relation'
    __parent: Any
    __embedded: Any

    def __init__(self, display_name: str, column_name: str, column_db_type: str, owner: 'Relation', parent=None,
                 embedded: 'Attribute | None' = None, nullable: bool = True, optional: bool = False, description: str | None = None):
        """Create a typed attribute for a named column.

        ``embedded``, when set, is a fully-built alternate Attribute pointing at a flat column
        that satisfies this same property without the join ``parent`` depends on. The SQL
        generator decides at query-build time whether to use it (see sql_planner elision).

        ``nullable`` is whether the column can hold NULL, and ``optional`` is whether the property can be missing (its
        multiplicity starts at 0, or a navigation to it does). They are not the same fact, and each is used for
        something different: ``is_not_in`` matches NULL rows when the column is nullable, even for a required property,
        and an ordering or pattern comparison is guarded with IS NOT NULL when the property is optional, even over a
        column that is NOT NULL.

        ``description`` is what the property is documented as, kept on the column so a view that includes it can comment its column.
        """
        super().__init__()
        self.__display_name = display_name
        self.__column = Column(column_name, column_db_type, owner, nullable=nullable, description=description)
        self.__owner = owner
        self.__parent = parent
        self.__embedded = embedded
        self.__optional = optional

    def _arithmetic_operand(self) -> ColumnWithJoin:
        return self._column_with_join()

    def _function_input(self) -> ColumnWithJoin:
        return self._column_with_join()

    def _function_label(self) -> str:
        return self.__display_name

    def column(self) -> Column:
        """Return the underlying column metadata."""
        return self.__column

    def owner(self) -> 'Relation':
        """Return the relation the column belongs to."""
        return self.__owner

    def parent(self) -> Any:
        """Return the parent join, if this attribute is traversal-based."""
        return self.__parent

    def on_steps(self, step_of: Callable[[Any], Any]) -> 'Attribute':
        """This attribute read through the step that ``step_of`` gives for the one it is read through, and its embedded alternate through
        the one it gives for the alternate's. The attribute itself, when neither step is another."""
        parent = step_of(self.__parent) if self.__parent is not None else None
        embedded = self.__embedded.on_steps(step_of) if self.__embedded is not None else None
        if parent is self.__parent and embedded is self.__embedded:
            return self
        copied = copy.copy(self)
        copied.__parent = parent
        copied.__embedded = embedded
        return copied

    def embedded(self) -> 'Attribute | None':
        """Return the join-less alternate for this attribute, if one is mapped."""
        return self.__embedded

    def _column_with_join(self) -> ColumnWithJoin:
        """Return this attribute as a ColumnWithJoin, propagating its embedded alternate."""
        embedded_column_with_join = self.__embedded._column_with_join() if self.__embedded is not None else None
        return ColumnWithJoin(self.__column, self.__parent, embedded=embedded_column_with_join, optional=self.__optional)

    def display_name(self) -> str:
        """Return the human-readable display name."""
        return self.__display_name

    def _normalize_window_parts(self, parts):
        if parts is None:
            return []
        if isinstance(parts, (list, tuple)):
            return list(parts)
        return [parts]

    def _window_spec(self, partition_by=None, order_by=None, ascending: bool = True):
        """The window of a ranking or offset function. With no ``order_by`` the rows are ordered by this column itself, as
        ``ascending`` says: a window with no order ties every row, so ``rank`` would be 1 for all of them."""
        if order_by is None:
            order_by = self.ascending() if ascending else self.descending()
        elif not ascending:
            raise ValueError("A rank cannot be descending and also have an order of its own: give the direction in the order instead")
        return WindowSpecification(self._normalize_window_parts(partition_by), self._normalize_window_parts(order_by))

    def rank(self, method: str = 'min', ascending: bool = True, pct: bool = False,
             partition_by=None, order_by=None):
        """Assign a rank to each row within the window, following pandas ``Series.rank`` conventions.

        ``method`` controls tie-breaking:

        - ``'min'``   — tied rows share the lowest rank; the next rank skips.
        - ``'dense'`` — like ``'min'`` but ranks are contiguous (no gaps).
        - ``'first'`` — rows are numbered by order of appearance; no ties.

        When ``pct=True`` the result is a relative rank between 0 and 1:

        - default (``method!='max'``) — cumulative proportion using ``PERCENT_RANK`` semantics.
        - ``method='max'``            — cumulative proportion using ``CUME_DIST`` semantics.

        Rows are ranked by this column, smallest first, or largest first with ``ascending=False``. ``order_by`` ranks by
        something else instead, and then carries its own directions (``ascending=False`` with it is an error).
        """
        if pct:
            if method == 'max':
                func, name = WindowFunction.CUME_DIST, 'Cume Dist'
            else:
                func, name = WindowFunction.PERCENT_RANK, 'Percent Rank'
        elif method == 'first':
            func, name = WindowFunction.ROW_NUMBER, 'Row Number'
        elif method == 'dense':
            func, name = WindowFunction.DENSE_RANK, 'Dense Rank'
        else:
            func, name = WindowFunction.RANK, 'Rank'
        return WindowFunctionOperation(None, func, name, window=self._window_spec(partition_by, order_by, ascending))

    def qcut(self, buckets: int, partition_by=None, order_by=None):
        """Divide rows into ``buckets`` equal-sized groups and return each row's bucket number (1-based).

        Named after ``pandas.qcut``, which splits a series into quantile-based bins. Rows are ordered by this column, smallest
        first, unless ``order_by`` says otherwise.
        """
        return WindowFunctionOperation(None, WindowFunction.NTILE, 'Quantile',
                                       second_arg=buckets, window=self._window_spec(partition_by, order_by))

    def shift(self, periods: int = 1, fill_value=None, partition_by=None, order_by=None):
        """Return the column value offset by ``periods`` rows within the window, following pandas ``Series.shift``.

        - Positive ``periods`` look *back*: returns the value from ``periods`` rows before the current row.
        - Negative ``periods`` look *ahead*: returns the value from ``abs(periods)`` rows after the current row.
        - ``fill_value`` is returned when the offset row does not exist (at the start or end of the partition).

        Rows are ordered by this column, smallest first, unless ``order_by`` says otherwise.
        """
        extra_args = [] if fill_value is None else [fill_value]
        func = WindowFunction.LAG if periods >= 0 else WindowFunction.LEAD
        label = 'Lag' if periods >= 0 else 'Lead'
        return WindowFunctionOperation(
            self._column_with_join(),
            func,
            label + ' ' + self.__display_name,
            second_arg=abs(periods),
            extra_args=extra_args,
            window=self._window_spec(partition_by, order_by),
        )

    def first(self, partition_by=None, order_by=None):
        """Return the first value of this column in the window frame."""
        return WindowFunctionOperation(
            self._column_with_join(),
            WindowFunction.FIRST_VALUE,
            'First ' + self.__display_name,
            window=self._window_spec(partition_by, order_by),
        )

    def last(self, partition_by=None, order_by=None):
        """Return the last value of this column in the window frame."""
        return WindowFunctionOperation(
            self._column_with_join(),
            WindowFunction.LAST_VALUE,
            'Last ' + self.__display_name,
            window=self._window_spec(partition_by, order_by),
        )

    def count(self) -> IntegerAggregateOperation:
        """Return a count aggregation for this Attribute."""
        return IntegerAggregateOperation(self._column_with_join(), AggregateOperator.COUNT, self.__display_name + ' Count')

    def count_distinct(self) -> IntegerAggregateOperation:
        """Return the number of different non-NULL values in the group: ``COUNT(DISTINCT column)``."""
        return IntegerAggregateOperation(self._column_with_join(), AggregateOperator.COUNT_DISTINCT,
                                  self.__display_name + ' Count Distinct')

    def fill_null(self, default: str | int | float | bool) -> ScalarFunctionOperation:
        """Return the value, or ``default`` when it is NULL: ``name().fill_null("N/A")``. Like ``Series.fillna``."""
        if not isinstance(default, (str, int, float, bool)):
            raise TypeError("A default for a missing value must be text, a number or a boolean")
        return self._coalesce_type()(self._column_with_join(), ScalarFunction.COALESCE,
                                     'Fill Null ' + self.__display_name, extra_args=[default])

    def _coalesce_type(self) -> Callable[..., ScalarFunctionOperation]:
        """The operation that holds ``fill_null``'s result: one of the column's own type where there is one."""
        return UntypedFunctionOperation

    def ascending(self, nulls: str | None = None) -> SortOperation:
        """Return an ascending sort operation for this Attribute. A missing value is the smallest value, so it comes first, unless
        ``nulls`` is ``"last"``."""
        return SortOperation(self._column_with_join(), SortDirection.ASC, _nulls_first(SortDirection.ASC, nulls))

    def descending(self, nulls: str | None = None) -> SortOperation:
        """Return a descending sort operation for this Attribute. A missing value is the smallest value, so it comes last, unless
        ``nulls`` is ``"first"``."""
        return SortOperation(self._column_with_join(), SortDirection.DESC, _nulls_first(SortDirection.DESC, nulls))

    def is_none(self) -> Condition:
        """Return a filter that matches rows where this column is NULL. Equivalent to ``is None`` in Python."""
        return IsNullOperation(self._column_with_join())

    def is_not_none(self) -> Condition:
        """Return a filter that matches rows where this column is not NULL. Equivalent to ``is not None`` in Python."""
        return IsNotNullOperation(self._column_with_join())
