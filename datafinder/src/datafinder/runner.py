import datetime
from typing import Any, Callable, Literal, Mapping, Sequence, Union, overload
from sqlglot.dialects.dialect import Dialect

from datafinder import Attribute, DataFrame
from datafinder.sql_generator import query_sql_to_string, to_sql, view_sql_to_string, view_statements
from datafinder.sql_strings import sql_for_dialect
from datafinder.session import NO_SESSION, NoRuntimeError, current_session
from datafinder.sql_query_builder import (
    _column_name, _column_of, _column_type, _stage, build_query_specification, check_view_joins, column_types, display_alias, dropped, labelled,
    made_distinct, relation_numbers as _relation_numbers, accepts_group_by, sorted_by, taken, _with_clauses, stores_read)
from datafinder.typed_attributes import as_condition, typed_attribute
from model.mapping import Mapping as DataMapping
from model.iso_dates import parse_date, parse_datetime
from model.milestoning import AsOf, ProcessingTemporalColumns, milestoning_columns_of
from model.naming import to_snake_case
from model.relational import (
    quoted, Condition,
    Alias, JoinKind, JoinOperation, NoOperation, OrderedQuerySpecification, QueryExpression, QuerySpecification, Relation, RelationExistsOperation,
    RelationalOperationElement, SortOperation, Table, TableAlias, UnionOperation, LogicalOperation, LogicalOperator, ConstantOperation,
    ArithmeticOperation, ScalarFunction, ScalarFunctionOperation, ColumnWithJoin, Column, ComparisonOperation, VECTOR_METRICS,
    AggregateOperation, CountAllOperation)
from model.view import MaterializedView, Refresh, View, ViewDefinitionError, contains_aggregate, contains_aggregate_or_window


def convert_date_time(maybe_datetime) -> datetime.datetime | datetime.date:
    """Convert a processing date input. A date (or "YYYY-MM-DD" string) stays a date, so it is rendered as a date
    literal in SQL; a datetime (or "YYYY-MM-DD HH:MM:SS" string) stays a timestamp."""
    if isinstance(maybe_datetime, str):
        try:
            return parse_date(maybe_datetime) if len(maybe_datetime) == 10 else parse_datetime(maybe_datetime)
        except ValueError:
            raise ValueError("A processing time written as text must be 'YYYY-MM-DD HH:MM:SS' or 'YYYY-MM-DD'") from None
    elif isinstance(maybe_datetime, datetime.datetime):  # before date: datetime is a subclass of date
        return maybe_datetime
    elif isinstance(maybe_datetime, datetime.date):
        return maybe_datetime
    else:
        raise TypeError("A processing time must be text, a datetime or a date")

def convert_date(maybe_date) -> datetime.date:
    if isinstance(maybe_date, str):
        try:
            return parse_date(maybe_date)
        except ValueError:
            raise ValueError("A business date written as text must be 'YYYY-MM-DD'") from None
    elif isinstance(maybe_date, datetime.date):
        return maybe_date
    else:
        raise TypeError("A business date must be text or a date")


_DEFAULT_TIMEOUT_MS = 60_000



def _attributes(alias: TableAlias) -> dict[str, Attribute]:
    """The columns of a relation under a name, as a query that reads from it sees them: a typed attribute for each, named
    as ``_column_name`` names it and owned by the alias."""
    names = [_column_name(element) for element in alias.columns]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise ValueError(f"Each column of a result needs its own name, but {quoted(duplicates)} {'is' if len(duplicates) == 1 else 'are'} used more than once: rename them with an alias")
    return {name: typed_attribute(name, _column_type(element), alias) for name, element in zip(names, alias.columns)}


class Row:
    """A row of a result as a function of it reads it: its columns are attributes, ``r.price``. The
    columns are known when the query is built, so a name that is not one is refused then, with the columns there are."""

    def __init__(self, attributes: Mapping[str, Any]):
        object.__setattr__(self, "_columns", attributes)

    def __getattr__(self, name: str) -> Any:
        columns = object.__getattribute__(self, "_columns")
        if name not in columns:
            raise AttributeError(f"No column '{name}' in this result: its columns are {list(columns)}")
        return columns[name]

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("A row is read, not changed: use extend() to add a column")


def exists(other: 'FinderResult', condition: Callable[['Row'], Condition]) -> RelationExistsOperation:
    """Whether ``other`` has a row for which ``condition`` holds, as SQL's ``EXISTS``. It is a
    condition, for the ``filter`` of a result: the function is of a row of ``other``, and it reads the row being filtered from
    the function it is in. ``~exists(...)`` is ``NOT EXISTS``, and conditions are combined with ``&`` and ``|``::

        late_lines.filter(lambda l1: exists(lines, lambda l2: (l2.order == l1.order) & (l2.supplier != l1.supplier))
                                     & ~exists(late, lambda l3: (l3.order == l1.order) & (l3.supplier != l1.supplier)))
    """
    if not callable(condition):
        raise TypeError("The condition of an exists is a function of a row of the other result, which gives a comparison with a column of the row being filtered")
    relation, _ = other._relation()
    # a name of its own each time, so that a result tested against itself reads as two relations
    inner = TableAlias(relation.relation, f"relation{next(_relation_numbers)}")
    test = as_condition(condition(Row(_attributes(inner))))
    if not isinstance(test, Condition):
        raise TypeError("The condition of an exists gives a comparison, such as o.key == r.key (combine comparisons with & and |, each in brackets)")
    return RelationExistsOperation(inner, test)


class GroupedRows:
    """The rows of a result grouped by keys: what ``group_by(lambda r: r.dept)`` gives, which can only be aggregated."""

    def __init__(self, result: 'FinderResult', keys: Sequence[Callable[['Row'], Any]]):
        self._result = result
        self._functions = list(keys)
        self._keys_of(result._row(), None)  # a key that is not a column or a named expression is refused when the grouping is written

    def _keys_of(self, row: 'Row', names: dict[int, str] | None) -> list:
        """The keys, read from ``row``. ``names`` are the names of the columns of a select, when the row is of what they are made of: a key that is
        one of those is named as the column is."""
        keys: list = []
        for function in self._functions:
            found = function(row)
            for key in (found if isinstance(found, (tuple, list)) else [found]):
                if names is not None and id(key) in names:
                    key = Alias(key, names[id(key)])
                keys.append(key)
        for key in keys:
            if isinstance(key, Attribute):
                continue
            if isinstance(key, Alias) and not isinstance(key.element, Alias):
                continue
            raise ValueError("A group_by key is a column, or an expression named with alias(), such as the year of a date named \"year\"")
        return keys

    def _aggregates_of(self, row: 'Row', keys: list, columns: dict[str, Callable[['Row'], Any]]) -> list[Alias]:
        shown = [key.name if isinstance(key, Alias) else key.display_name() for key in keys]
        aggregates: list[Alias] = []
        for name, function in columns.items():
            expression = function(row)
            if not contains_aggregate(expression):
                raise TypeError(f"The column '{name}' is not an aggregate of the rows of a group (sum, count, average, min, "
                                "max, ...), so it has no one value for the group")
            if name in shown or any(name == existing.name for existing in aggregates):
                raise ValueError(f"The column '{name}' is named twice in this aggregate")
            aggregates.append(Alias(expression, name))
        return aggregates

    def aggregate(self, **columns: Callable[['Row'], Any]) -> 'FinderResult':
        """The keys, and a column for each keyword that is an aggregate of the rows of its group::

            rows.group_by(lambda r: r.dept).aggregate(headcount=lambda r: r.id.count(),
                                                      avg_salary=lambda r: r.salary.average())
        """
        if not columns:
            raise ValueError("An aggregate needs at least one column, each an aggregate of the rows of a group (sum, count, average, min, max, ...)")
        for name, function in columns.items():
            if not callable(function):
                raise TypeError(f"The column '{name}' is a function of a row: aggregate({name}=lambda r: r.price.sum())")
        result = self._result
        shown = result._shown()
        if shown is not None:  # the rows are grouped in the select they are read in
            try:
                keys = self._keys_of(Row(shown), {id(element): name for name, element in shown.items()})
                aggregates = self._aggregates_of(Row(shown), keys, columns)
            except AttributeError:
                pass  # a column of the select is something that has not what a column of a relation has: read it as a column of the select
            else:
                return result._grouped(keys, aggregates)
        keys = self._keys_of(result._row(), None)
        aggregates = self._aggregates_of(result._row(), keys, columns)
        return result._step([*keys, *aggregates], group_by=[key.element if isinstance(key, Alias) else key for key in keys])


def _union_side(result: 'FinderResult', all: bool) -> QueryExpression:
    """A result as one side of a union. A union of the same operator is that union itself, not a SELECT over it, so
    ``a.concatenate(b).concatenate(c)`` is one flat chain of unions."""
    query = result._query
    if (isinstance(query.table, TableAlias) and isinstance(query.table.relation, UnionOperation) and query.table.relation.all == all
            and isinstance(query.filter, NoOperation) and not (query.group_by or query.distinct or query.having)
            and query.limit is None and query.offset is None and not query.order_by):
        return query.table.relation
    return labelled(query)


class FinderResult(DataFrame):
    """The rows of a query. A step written after it gives a result of its own and leaves this one as it was."""

    def __init__(self, business_date: datetime.date | None,
                 processing_datetime: datetime.datetime | datetime.date | None,
                 columns: Sequence, table: Relation, op: Condition,
                 business_date_to: datetime.date | None = None,
                 processing_datetime_to: datetime.datetime | datetime.date | None = None,
                 *, query: OrderedQuerySpecification | None = None, mapping: DataMapping | None = None):
        self._mapping = mapping
        self._start(query if query is not None else build_query_specification(
            business_date, processing_datetime, columns, table, as_condition(op), business_date_to=business_date_to,
            processing_datetime_to=processing_datetime_to))

    def _start(self, query: OrderedQuerySpecification, timeout_ms: int = _DEFAULT_TIMEOUT_MS, relation_name: str | None = None) -> None:
        self._query: OrderedQuerySpecification = query
        self._timeout_ms: int = timeout_ms
        # the query as a relation that a step reads, which the columns of this result belong to
        self._alias: TableAlias = TableAlias(labelled(query), relation_name or f"relation{next(_relation_numbers)}")

    @property
    def _as_of(self) -> AsOf:
        """The dates the rows are read as of."""
        as_of = self._query.as_of
        assert as_of is not None
        return as_of

    @property
    def _table(self) -> Relation:
        """What the rows are read from."""
        table = self._query.table
        assert table is not None
        return table

    def _then(self, query: OrderedQuerySpecification) -> 'FinderResult':
        """A result of a step written after this one."""
        result = FinderResult.__new__(FinderResult)
        result._mapping = self._mapping
        # a change to the same select shows the columns of this result, so it is the same relation
        result._start(query, self._timeout_ms, self._alias.name if query.table is self._query.table else None)
        return result

    # --- a result as a relation, for what follows it ---------------------------------------------------------------

    def _relation(self) -> tuple[TableAlias, dict[str, Any]]:
        """This result as a relation: its query, with each column named for what reads it."""
        return self._alias, _attributes(self._alias)

    def columns(self) -> list[str]:
        """The names of this result's columns as what follows it reads them."""
        return list(self._relation()[1])

    def __getitem__(self, name: str) -> Any:
        """A column of this result by name, to order a ``concatenate``d result by: ``rows.order_by(rows["name"].ascending())``."""
        attributes = self._relation()[1]
        if name not in attributes:
            raise ValueError(f'No column "{name}" in this result: its columns are {quoted(attributes)}')
        return attributes[name]

    def concatenate(self, other: 'FinderResult', all: bool = False) -> 'FinderResult':
        """The rows of this result and of ``other``, which has the same columns: ``UNION`` (each distinct row once), or
        ``UNION ALL`` with ``all=True``. The result is a result like any other: it can be
        ordered, limited and concatenated again. Its columns are named as ``columns()`` gives them."""
        left, right = self.columns(), other.columns()
        if left != right:
            raise ValueError(f"The results being concatenated need the same columns, but one has {quoted(left)} and the other has {quoted(right)}")
        return self._of(TableAlias(UnionOperation(_union_side(self, all), _union_side(other, all), all),
                                   f"relation{next(_relation_numbers)}"))

    def _of(self, alias: TableAlias) -> 'FinderResult':
        """A result of every column of a relation that is read under a name of its own."""
        return self._then(build_query_specification(None, None, [Alias(a, n) for n, a in _attributes(alias).items()], alias, NoOperation()))

    def _row(self) -> 'Row':
        return Row(self._relation()[1])

    def _shown(self) -> dict[str, RelationalOperationElement] | None:
        """What this result shows, by the name that reads it, when a step can be part of its select: each column is what it is worked out from,
        so a condition or a column made of them is written over the columns of the select and not over a select of it. Nothing when the select
        has gone beyond what a step can be added to: it groups, is distinct, is ordered, offset or limited (a step comes after those), or shows
        an aggregate, a window or something that is not a column, a constant, arithmetic or a function (what could hold one is not known)."""
        query = self._query
        if _stage(query) != 0 or query.group_by or query.having is not None:
            return None
        shown: dict[str, RelationalOperationElement] = {}
        for column in query.columns:
            element = column
            while isinstance(element, Alias):
                element = element.element
            if not isinstance(element, (Attribute, ColumnWithJoin, Column, ConstantOperation, ArithmeticOperation, ScalarFunctionOperation,
                                        ComparisonOperation, LogicalOperation)) or contains_aggregate_or_window(element):
                return None
            name = _column_name(column)
            if name in shown:
                return None  # a name twice is refused when a step reads this result as a relation
            shown[name] = element
        return shown

    def _shown_grouped(self) -> dict[str, RelationalOperationElement] | None:
        """What this result shows, by the name that reads it, when it groups and nothing comes after the grouping (no distinct, order, offset or
        limit): a condition on those columns is a HAVING, written over what each column is, a grouping column or an aggregate. Nothing when
        a column is a window, or is anything but a column, a constant, arithmetic, a function or an aggregate of them."""
        query = self._query
        if _stage(query) != 0 or not query.group_by:
            return None
        shown: dict[str, RelationalOperationElement] = {}
        for column in query.columns:
            element = column
            while isinstance(element, Alias):
                element = element.element
            if not isinstance(element, (Attribute, ColumnWithJoin, Column, ConstantOperation, ArithmeticOperation, ScalarFunctionOperation,
                                        ComparisonOperation, LogicalOperation, AggregateOperation, CountAllOperation)):
                return None
            if contains_aggregate_or_window(element) and not contains_aggregate(element):
                return None  # a window cannot be in a HAVING
            name = _column_name(column)
            if name in shown:
                return None
            shown[name] = element
        return shown

    def _grouped(self, keys: list, aggregates: list[Alias]) -> 'FinderResult':
        """This result's rows grouped by ``keys``, with ``aggregates`` over each group, in its own select."""
        return self._then(_with_clauses(self._query, columns=[*keys, *aggregates], group_by=[key.element if isinstance(key, Alias) else key for key in keys]))

    def _folded(self, shown: dict[str, RelationalOperationElement], **changes) -> 'FinderResult':
        """This result with a step added to its select."""
        return self._then(_with_clauses(self._query, **changes))

    def _step(self, display: Sequence, op: Condition | None = None, group_by: Sequence = ()) -> 'FinderResult':
        """A result that reads from this one: a query over this result's query."""
        return self._then(build_query_specification(
            None, None, display, self._relation()[0], NoOperation() if op is None else op, group_by=list(group_by)))

    def filter(self, *conditions: Callable[['Row'], Condition]) -> 'FinderResult':
        """The rows of this result for which every condition holds: each
        condition is a function of a row that reads its columns as attributes, including one that a window function, an
        aggregate or ``extend`` made, which a ``WHERE`` over the rows themselves cannot do::

            rows.filter(lambda r: r.price > 250.0)
        """
        for condition in conditions:
            if not callable(condition):
                raise TypeError("A filter condition is a function of a row: filter(lambda r: r.price > 250.0)")

        def together(row: 'Row') -> Condition | None:
            op: Condition | None = None
            for condition in conditions:
                op = as_condition(condition(row)) if op is None else op.and_(as_condition(condition(row)))
            return op

        shown = self._shown()
        if shown is not None:
            try:
                op = together(Row(shown))
            except AttributeError:
                pass  # a column of the select is something that has not what a column of a relation has: read it as a column of the select
            else:
                if op is not None:
                    asked = self._query.filter
                    return self._folded(shown, filter=op if isinstance(asked, NoOperation) else asked.and_(op))
        grouped = self._shown_grouped()
        if grouped is not None:
            try:
                op = together(Row(grouped))
            except AttributeError:
                pass
            else:
                if op is not None:  # a condition of the groups is a HAVING of the select that groups, not a select over it
                    asked = self._query.having
                    return self._folded(grouped, having=op if asked is None else asked.and_(op))
        return self._step(list(self._relation()[1].values()), together(self._row()))

    def extend(self, **columns: Callable[['Row'], Any]) -> 'FinderResult':
        """This result with more columns, each named by its keyword and worked out from a row.
        A window adds an aggregate over the rows to each row::

            rows.extend(double=lambda r: r.price * 2.0,
                        top=lambda r: r.price.max().over(partition_by=[r.account]))
        """
        for name, expression in columns.items():
            if not callable(expression):
                raise TypeError(f"The column '{name}' is a function of a row: extend({name}=lambda r: ...)")

        def made_of(row: 'Row') -> list[Alias]:
            return [Alias(expression(row), name) for name, expression in columns.items()]

        shown = self._shown()
        if shown is not None and not set(columns) & set(shown):
            try:
                made = made_of(Row(shown))
            except AttributeError:
                pass  # a column of the select is something that has not what a column of a relation has: read it as a column of the select
            else:
                if not any(contains_aggregate(m) for m in made):  # a window keeps every row, so it is a column of this select, though nothing after it can fold
                    return self._folded(shown, columns=[*self._query.columns, *made])
        return self._step([*self._relation()[1].values(), *made_of(self._row())])

    def select(self, *names: str) -> 'FinderResult':
        """Only some of this result's columns, by name. To rename or work out a
        column use ``extend`` first."""
        _, attributes = self._relation()
        missing = [n for n in names if n not in attributes]
        if missing:
            raise ValueError(f"No {'column' if len(missing) == 1 else 'columns'} {quoted(missing)} in this result: its columns are {quoted(attributes)}")
        shown = self._shown()
        if shown is not None:  # the columns of the select that are asked for, in the order asked for
            by_name = {_column_name(c): c for c in self._query.columns}
            return self._folded(shown, columns=[by_name[n] for n in names])
        return self._step([attributes[n] for n in names])

    def join(self, other: 'FinderResult', condition: Callable[['Row', 'Row'], Condition],
             how: Literal["inner", "left", "right", "full"]) -> 'FinderResult':
        """The rows of this result put together with the rows of ``other``. The condition is a function
        of a row of each (bracket each comparison, and join them with ``&`` or ``|``: ``and`` and ``or`` would drop one)::

            orders.join(customers, lambda o, c: o.customer_id == c.id, how="inner")     # only orders that have a customer
            orders.join(customers, lambda o, c: o.customer_id == c.id, how="left")      # every order, with a customer or NULL
            lines.join(others, lambda a, b: (a.order == b.order) & (a.supplier != b.supplier), how="inner")

        ``how`` is one of ANSI SQL's join types: ``inner``, or ``left``, ``right`` or ``full``, the outer joins that keep the
        rows that find no match, with NULL for the other side's columns.

        The columns of the two must be named differently: name them with ``alias()``, or ``extend`` then
        ``select``."""
        try:
            kind = JoinKind(how)
        except ValueError:
            raise ValueError(f"A join is one of {[k.value for k in JoinKind]}, not '{how}'") from None
        if not callable(condition):
            raise TypeError("A join condition is a function of a row of each result, which gives a comparison of their columns")
        left_alias, left = self._relation()
        right_alias, right = other._relation()
        repeated = sorted(set(left) & set(right))
        if repeated:
            raise ValueError(f"A join needs the columns of its two sides named differently, but {repeated} are on both: "
                             "name them with alias(), or extend() then select()")
        test = as_condition(condition(Row(left), Row(right)))
        if not isinstance(test, Condition):
            raise TypeError("A join condition gives a comparison, such as a.key == b.key (combine comparisons with & and |, each in brackets)")
        columns = [Alias(a, n) for n, a in (*left.items(), *right.items())]
        joined = QuerySpecification(columns, NoOperation(), table=left_alias, joins=[JoinOperation('', right_alias, test, kind)])
        return self._of(TableAlias(joined, f"relation{next(_relation_numbers)}"))

    @overload
    def group_by(self, *keys: Callable[['Row'], Any]) -> 'GroupedRows': ...  # pyright: ignore[reportOverlappingOverload]
    @overload
    def group_by(self, *keys: Any) -> 'FinderResult': ...
    def group_by(self, *keys) -> 'GroupedRows | FinderResult':
        """Group the rows. Given finder attributes, the aggregates selected next to them are grouped by them, and the result
        is this one. Given a function of a row, the rows of this result are grouped by
        the key it returns (a column, or a tuple of them; an expression is named with ``alias``), and the result of
        ``aggregate`` on that is a step over this one::

            rows.group_by(lambda r: r.dept).aggregate(headcount=lambda r: r.id.count())
            rows.group_by(lambda r: (r.dept, r.title)).aggregate(total=lambda r: r.salary.sum())
        """
        functions = [callable(key) for key in keys]
        if keys and all(functions):
            return GroupedRows(self, keys)
        if any(functions):
            raise TypeError("group_by takes finder attributes, or functions of a row, not both")
        return self._then(_with_clauses(self._read("group_by"), group_by=list(keys)))

    def _read(self, name: str) -> OrderedQuerySpecification:
        """The query of the rows a finder reads, which is what ``group_by`` and ``having`` apply to. They come before a distinct, an order, an
        offset and a limit, so they cannot follow one."""
        if not accepts_group_by(self._query):
            step = name.replace("_", " ")
            raise ValueError(f"A {step} applies to the rows a finder reads, so it must come before distinct, order, offset and limit: "
                             f"put the {step} first, or group the rows after them in a separate step")
        return self._query

    def aggregate(self, **columns: Callable[['Row'], Any]) -> 'FinderResult':
        """One row for the whole of this result, each column named by its keyword and an aggregate of the rows:
        ``rows.aggregate(total=lambda r: r.salary.sum())``."""
        return GroupedRows(self, ()).aggregate(**columns)

    def _own(self, element: RelationalOperationElement) -> RelationalOperationElement:
        """A column of this result, as ``result["name"]`` gives it, is what this result shows under that name: so
        ``result.order_by(result["name"].ascending())`` orders by the column, not by a column of a later query."""
        column = _column_of(element)
        if column is None or not isinstance(column.owner, TableAlias) or column.owner.name != self._alias.name:
            return element
        shown = {_column_name(c): c for c in self._query.columns}
        found = shown.get(column.name)
        if found is None:
            return element
        inner = found.element if isinstance(found, Alias) else found
        # a column is ordered by itself, and an expression by the name it is selected under
        return inner._column_with_join() if isinstance(inner, Attribute) else found

    def order_by(self, *sort_ops: SortOperation) -> 'FinderResult':
        """Order the rows. Calls accumulate: the sorts of the latest call take priority and earlier ones order the
        rows it leaves tied, as in ``df.sort_values(a).sort_values(b)``. Sorting a column again replaces its earlier
        direction. Rows that are already dropped or taken are ordered after that, as a step over them."""
        sorts = [SortOperation(self._own(s.column), s.direction, s.nulls_first) for s in sort_ops]
        source = self._query.table
        if isinstance(source, TableAlias) and source.name.startswith("relation"):  # a step over a result, not over a mapped query
            for sort in sorts:
                column = _column_of(sort.column)
                if column is not None and isinstance(column.owner, Table):
                    raise ValueError(f"The rows of a step are ordered by the columns of the result before it: {list(self.columns())} "
                                     f"(result[\"{column.name}\"].ascending()), not by a column of the table it was first read from")
        return self._then(sorted_by(self._query, sorts))

    def limit(self, n: int) -> 'FinderResult':
        """The first ``n`` rows. Taking again takes from the rows taken."""
        if n < 0:
            raise ValueError("A limit cannot be negative")
        return self._then(taken(self._query, n))

    def nearest(self, distance, k: int) -> 'FinderResult':
        """The ``k`` rows nearest to a vector: those with the smallest ``cosine_distance`` or ``l2_distance`` of a vector column, or the
        largest ``inner_product`` (a similarity, so the nearest are the most similar). A row with no vector is never among them. It is an exact
        search of the rows the query reads, and an engine may answer it from an approximate index::

            company.find_all([f.name(), distance], f.category().eq("Technology")).nearest(distance, 10)
        """
        if getattr(distance, "function", None) not in VECTOR_METRICS:
            raise ValueError("A nearest search must be of a distance (cosine, L2 or inner product) between a vector column and a vector")
        if k < 1:
            raise ValueError("A nearest search must ask for at least one row")
        largest = distance.function == ScalarFunction.INNER_PRODUCT
        return self.order_by(distance.descending(nulls="last") if largest else distance.ascending(nulls="last")).limit(k)

    def offset(self, n: int) -> 'FinderResult':
        """Skip the first ``n`` rows. Sort the rows first: without an order, which rows come first is not defined. Rows that were
        already taken are skipped after that: ``limit(5).offset(2)`` is three rows."""
        if n < 0:
            raise ValueError("An offset cannot be negative")
        return self._then(dropped(self._query, n))

    def slice(self, start: int, stop: int) -> 'FinderResult':
        """Rows ``start`` up to but not including ``stop``, counting from 0: ``offset(start).limit(stop - start)``."""
        if start < 0 or stop < start:
            raise ValueError("A slice must start at 0 or later and stop at or after its start")
        return self.offset(start).limit(stop - start)

    def having(self, *conditions: Condition) -> 'FinderResult':
        """Keep the groups for which every condition holds: ``HAVING``. A condition tests an aggregate or a grouping
        column: ``f.find_all([f.category(), count_all()]).group_by(f.category()).having(count_all() > 1)``.
        Calls accumulate, as ``and_`` does."""
        read = self._read("having")
        having = read.having
        for condition in map(as_condition, conditions):
            having = condition if having is None else having.and_(condition)
        return self._then(_with_clauses(read, having=having))

    def distinct(self) -> 'FinderResult':
        """Return each distinct row once: ``SELECT DISTINCT``."""
        return self._then(made_distinct(self._query))

    def timeout(self, milliseconds: int) -> 'FinderResult':
        self._timeout_ms = milliseconds
        return self

    def _runner(self):
        """What runs this query: with a session, the connection of the data store its tables are in, on the runtime of its mapping; a query that reads
        tables of more than one data store is refused, whatever runs it. With no session there is nothing to run it on."""
        stores = stores_read(self._query)
        if len(stores) > 1:
            raise NotImplementedError(f"A query that reads tables of more than one data store ({', '.join(stores)}) is not supported yet")
        session = current_session()
        if session is None:
            raise NoRuntimeError(NO_SESSION)
        return session.runner_for(self._mapping.name if self._mapping is not None else None, stores)

    def _execute(self) -> DataFrame:
        q, a = self._query, self._as_of
        return self._runner().select(
            a.business_date, a.processing_datetime, q.columns, q.table, q.filter, list(q.order_by), list(q.group_by), q.limit,
            self._timeout_ms, business_date_to=a.business_date_to, distinct=q.distinct, offset=q.offset,
            having=q.having, processing_datetime_to=a.processing_datetime_to,
        )

    def to_view(self, name: str, schema: str) -> 'ViewDefinition':
        """Define a SQL view from this query: ``schema.name``.

        A view has no dates, so ``find_all`` must have been called with ``None`` for the business date and
        processing time. The view exposes the root table's milestoning columns instead, and every joined
        milestoned table is pinned to the version that applied when the root row was recorded. A view also
        has no ORDER BY or row limit; to order the rows you read back give ``select_view`` the columns to order by.
        Each column is named after its display name in snake_case, e.g. "Account Name" becomes ``account_name``.
        """
        q, a = self._query, self._as_of
        if (a.business_date is not None or a.business_date_to is not None
                or a.processing_datetime is not None or a.processing_datetime_to is not None):
            raise ViewDefinitionError(
                "A view has no dates: give no business date or processing time, and the view will "
                "expose the milestoning columns instead")
        if q.distinct:
            raise ViewDefinitionError("A view cannot be distinct")
        if q.offset is not None:
            raise ViewDefinitionError("A view has no row offset")
        if q.having is not None:
            raise ViewDefinitionError("A view has no filter on its groups; filter the rows you read back from it")
        if q.order_by or q.limit is not None:
            raise ViewDefinitionError(
                "A view cannot have an order or a row limit: order the rows when you read from the view")
        if not isinstance(q.table, Table):
            raise ViewDefinitionError("A view is defined over a table, not over a union")
        # a column the query named (``.alias("n")``) keeps its name, as the name of the view's column
        projection = [Alias(column.element, to_snake_case(column.name), column.description) if isinstance(column, Alias)
                      else Alias(column, to_snake_case(display_alias(column))) for column in q.columns]
        view = ViewDefinition(name, schema, q.table, projection, q.filter, list(q.group_by))
        check_view_joins(view)
        return view

    def to_sql(self) -> str:
        return query_sql_to_string(self._query)

    def runner_sql(self) -> str:
        """The SQL that the registered runner sends to its database for this query: ``to_sql()`` as that backend spells it."""
        q, a = self._query, self._as_of
        return self._runner().sql(
            a.business_date, a.processing_datetime, q.columns, q.table, q.filter, list(q.order_by), list(q.group_by), q.limit,
            business_date_to=a.business_date_to, distinct=q.distinct, offset=q.offset, having=q.having,
            processing_datetime_to=a.processing_datetime_to,
        )

    def to_pandas(self):
        return self._execute().to_pandas()

    def to_numpy(self):
        return self._execute().to_numpy()


class ViewDefinition(View):
    """A relational View that can render itself as DDL. A runner creates it (``create_or_replace``) and reads its rows (``select_view``)."""

    def materialized(self, refresh: Refresh | None = None) -> 'MaterializedViewDefinition':
        """The same view as a materialized view, whose rows are stored and refreshed as ``refresh`` says (on request, by default). A backend that has no
        materialized views, or none refreshed so, refuses it when the DDL is written."""
        return MaterializedViewDefinition(self.name, self.schema, self.table, self.projection, self.filter, self.declared_group_by, refresh)

    def to_sql(self, dialect: 'str | type[Dialect] | None' = None) -> str:
        """``CREATE OR REPLACE VIEW`` DDL, in generic SQL or transpiled to ``dialect`` (a sqlglot dialect by name, or an engine's ``DatabricksDialect``)."""
        return view_sql_to_string(self, dialect)


class MaterializedViewDefinition(ViewDefinition, MaterializedView):
    """A materialized view: what a ``ViewDefinition`` is, and the ``refresh`` of its rows."""

    def to_sql(self, dialect: 'str | type[Dialect] | None' = None) -> str:
        raise NotImplementedError("A materialized view is written for a backend: use the runner's ddl()")


def _check_columns(columns: Sequence[Attribute]) -> None:
    """What a query selects is a list of columns, and at least one: a date given first to a finder that has no milestoning is read as the columns."""
    if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence):
        raise TypeError("The columns of a query must be given as a list: dates come first only for a class with milestoning")
    if len(columns) == 0:
        raise ValueError("A query must select at least one column")


def convert_inputs_and_select(business_date: Union[datetime.date, str] | None,
                              processing_datetime: Union[datetime.datetime, datetime.date, str] | None,
                              columns: Sequence[Attribute], table: Table, op: Condition, *, mapping: DataMapping | None = None) -> FinderResult:
    _check_columns(columns)
    bd = None if business_date is None else convert_date(business_date)
    pdt = None if processing_datetime is None else convert_date_time(processing_datetime)
    return FinderResult(bd, pdt, columns, table, op, mapping=mapping)


def convert_inputs_and_select_for_date_range(
        business_date_from: Union[datetime.date, str],
        business_date_to: Union[datetime.date, str],
        processing_datetime: Union[datetime.datetime, datetime.date, str],
        columns: Sequence[Attribute], table: Table, op: Condition, *, mapping: DataMapping | None = None) -> FinderResult:
    if business_date_from is None:
        raise ValueError("A date range needs the business date it starts at")
    if business_date_to is None:
        raise ValueError("A date range needs the business date it ends at")
    if processing_datetime is None and isinstance(milestoning_columns_of(table), ProcessingTemporalColumns):
        raise ValueError("A date range over a table with a processing time needs a processing time")
    _check_columns(columns)
    # a table with no processing columns, such as a single business date, has no processing time to give
    bd_from = convert_date(business_date_from)
    bd_to = convert_date(business_date_to)
    pdt = None if processing_datetime is None else convert_date_time(processing_datetime)
    return FinderResult(bd_from, pdt, columns, table, op, business_date_to=bd_to, mapping=mapping)


def convert_inputs_and_select_for_processing_range(
        business_date: Union[datetime.date, str] | None,
        processing_from: Union[datetime.datetime, datetime.date, str],
        processing_to: Union[datetime.datetime, datetime.date, str],
        columns: Sequence[Attribute], table: Table, op: Condition, *, mapping: DataMapping | None = None) -> FinderResult:
    if processing_from is None:
        raise ValueError("processing_from is required for find_for_processing_range")
    if processing_to is None:
        raise ValueError("processing_to is required for find_for_processing_range")
    _check_columns(columns)
    bd = None if business_date is None else convert_date(business_date)
    return FinderResult(bd, convert_date_time(processing_from), columns, table, op,
                        processing_datetime_to=convert_date_time(processing_to), mapping=mapping)


def _check_view_columns(view: View, order_by: list[str] | None) -> None:
    unknown = [column for column in order_by or [] if column not in view.column_names()]
    if unknown:
        raise ValueError(f"Unknown view columns {unknown} — valid columns are: {view.column_names()}")


class QueryRunner:
    """What runs the queries of one connection to a data store: a ``MappingRuntime`` holds one for each store it has a connection for (``datafinder.session``).

    A SQL backend gives ``dialect`` and ``run`` (and ``execute_ddl``, ``quoted`` and ``close`` as it needs): ``sql``, ``select`` and ``read_view`` are written
    here from them. A backend that is not SQL (GraphQL) gives ``select`` and ``sql`` itself."""
    dialect: 'str | type[Dialect] | None' = None
    # How the SQL of the query is written for the backend: every name quoted, for a backend that reads an unquoted name as upper case (Oracle) or lower case
    # (PostgreSQL) where the mapping gives it as written; and whether sqlglot checks the SQL of the query first (the dialect rewrites it, so it is not needed).
    identify_names: bool = False
    validate_sqlglot: bool = False

    def sql(self, business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
            columns: Sequence[Attribute], table: Relation, op: Condition,
            order_by: list[SortOperation] | None = None, group_by: list | None = None,
            limit: int | None = None, business_date_to: datetime.date | None = None, distinct: bool = False,
            offset: int | None = None, having=None,
            processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
        """The SQL that ``select`` sends to the backend, which is its own spelling of the query's SQL."""
        generic_sql = to_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, validate_sqlglot=self.validate_sqlglot,
                             business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                             processing_datetime_to=processing_datetime_to)
        assert self.dialect is not None, f"{type(self).__name__} has no dialect"
        return sql_for_dialect(generic_sql, self.dialect, identify=self.identify_names)

    def run(self, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
        """Run the SQL on the backend and give its rows, as the ``types`` of the query's columns (when it has them), within the time."""
        raise NotImplementedError()

    def select(self, business_date: datetime.date, processing_datetime: datetime.datetime | datetime.date,
               columns: Sequence[Attribute], table: Relation, op: Condition,
               order_by: list[SortOperation] | None = None, group_by: list | None = None,
               limit: int | None = None, timeout_ms: int = _DEFAULT_TIMEOUT_MS,
               business_date_to: datetime.date | None = None, distinct: bool = False,
               offset: int | None = None, having=None,
               processing_datetime_to: datetime.datetime | datetime.date | None = None) -> DataFrame:
        query = self.sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                         distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return self.run(query, timeout_ms, column_types(columns))

    def execute_ddl(self, statements: list[str]) -> None:
        """Run the statements, in order, on the backend."""
        raise NotImplementedError()

    def quoted(self, identifier: str) -> str:
        """A name of a schema, a view or a column as the backend quotes it."""
        raise NotImplementedError()

    def view_name(self, view: View) -> str:
        """The name that a query reads a view by."""
        return f"{self.quoted(view.schema)}.{self.quoted(view.name)}"

    def read_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = _DEFAULT_TIMEOUT_MS) -> DataFrame:
        """The rows of a view, in the order of the columns given (``select_view`` has checked the columns)."""
        query = f"SELECT * FROM {self.view_name(view)}"
        if order_by:
            query += " ORDER BY " + ", ".join(self.quoted(column) for column in order_by)
        return self.run(query, timeout_ms)

    def close(self) -> None:
        """Release what the connection holds. The default holds nothing."""

    def ddl(self, view: View, comments: bool = False) -> list[str]:
        """The statements, in order and in the backend's spelling, that create the view (``view_statements`` in the dialect)."""
        return view_statements(view, self.dialect, comments)

    def create_or_replace(self, view: View, comments: bool = False) -> None:
        """Create the view on the backend, or replace the view of that name, with the comments of its columns when ``comments`` is set."""
        self.execute_ddl(self.ddl(view, comments))

    def select_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = _DEFAULT_TIMEOUT_MS) -> DataFrame:
        """Return all rows of a view that already exists, ordered by the named view columns."""
        _check_view_columns(view, order_by)
        return self.read_view(view, order_by, timeout_ms)
