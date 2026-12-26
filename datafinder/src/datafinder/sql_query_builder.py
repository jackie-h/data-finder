"""The query as a class form: a ``QuerySpecification`` of the relational operations of ``model.relational``, built from what a finder asked.

It holds what the query reads and how: the milestoning predicates of each table, the joins and the steps of the join tree, the filters on a join, the
sub-selects, and the stages of distinct, sort, limit and offset. It writes no SQL: ``sql_planner`` resolves the query and ``sql_strings`` writes it, into the string.
"""
import copy
import dataclasses
import decimal
import itertools
import datetime
from functools import reduce
from typing import Any, Callable, Iterable, Iterator, Sequence, cast
from datafinder import DateTimeAttribute, DateAttribute
from datafinder.attribute import Attribute
from model.milestoning import AsOf, MilestoningColumns, ProcessingTemporalColumns, SingleBusinessDateColumn, SingleProcessingDatetimeColumn, BusinessDateRangeColumns, MilestonedTable
from model.milestoning import milestoning_columns_of
from model.naming import to_snake_case
from model.view import View, ViewDefinitionError
from model.relational import NamedRelation, stores_of
from model.relational import IsNotNullOperation, Condition, Table, Relation, TableAlias, Operation, LogicalOperator, LogicalOperation, RelationalOperationElement, ComparisonOperation, ConstantOperation, ComparisonOperator, StringConstantOperation, DateConstantOperation, DateTimeConstantOperation, IntegerConstantOperation, DoubleConstantOperation, BooleanConstantOperation, DecimalConstantOperation, Column, NoOperation, JoinOperation, JoinTreeNodeOperation, UnaryOperation, ColumnWithJoin, AggregateOperation, AggregateOperator, SortOperation, CountAllOperation, ScalarFunctionOperation, DateExtractOperation, DateTruncOperation, DateArithmeticOperation, DateDiffOperation, CurrentDateOperation, CurrentTimestampOperation, IsNullOperation, WindowFunctionOperation, WindowFunction, Alias, ExistsOperation, NotExistsOperation, RelationExistsOperation, OrderedQuerySpecification, QuerySpecification, BinaryOperation, ArithmeticOperation, ConcatOperation, CaseOperation, IntervalOperation, IntervalConstantOperation, JoinKind, StringFunctionOperation


class TableAliasColumn(RelationalOperationElement):
    def __init__(self, column: Column, table_alias: TableAlias):
        super().__init__()
        self.column = column
        self.table_alias = table_alias


_OPERATION_LEAVES = (QuerySpecification, Column, Relation, str, Attribute, ColumnWithJoin, TableAliasColumn)


def _operation_parts(op: Any) -> Iterator[Any]:
    """The expressions an expression is made of: its operands, its sorts, and the partition and order of its window; none for a column, a relation or a constant."""
    if isinstance(op, _OPERATION_LEAVES) or not isinstance(op, RelationalOperationElement):
        return
    for value in vars(op).values():
        if isinstance(value, RelationalOperationElement):
            yield value
        elif isinstance(value, (list, tuple)):
            yield from (each for each in value if isinstance(each, RelationalOperationElement))


def map_operation(op: Any, replace: Callable[[Any], Any]) -> Any:
    """``op`` with each expression in it replaced as ``replace`` says: it returns the expression that takes the place of the one it is given, or None
    to keep that one and look at what it is made of. An expression none of whose parts changed is returned as it is."""
    replaced = replace(op)
    if replaced is not None:
        return replaced
    if isinstance(op, _OPERATION_LEAVES) or not isinstance(op, RelationalOperationElement):
        return op
    changes: dict = {}
    for name, value in vars(op).items():
        if isinstance(value, RelationalOperationElement):
            new = map_operation(value, replace)
            if new is not value:
                changes[name] = new
        elif isinstance(value, (list, tuple)):
            items = [map_operation(each, replace) for each in value]
            if any(new is not each for new, each in zip(items, value)):
                changes[name] = type(value)(items)
    if not changes:
        return op
    copied = copy.copy(op)
    for name, value in changes.items():
        setattr(copied, name, value)
    return copied


def _open_end_clause(end_attr, value, infinite_datetime: str | None) -> Condition:
    """Returns `end > value` normally, or `(end > value OR end IS NULL)` when infinite_datetime is None."""
    gt_op = end_attr > value
    if infinite_datetime is None:
        col_ref = ColumnWithJoin(end_attr.column(), end_attr.parent())
        return LogicalOperation(gt_op, LogicalOperator.OR, IsNullOperation(col_ref))
    return gt_op


def _and_all(ops: Iterable[Condition | None]) -> Condition | None:
    """The operations ANDed together left to right, ignoring the missing ones; None if there are none."""
    present = [op for op in ops if op is not None]
    return reduce(lambda left, right: LogicalOperation(left, LogicalOperator.AND, right),
                  present[1:], present[0]) if present else None


def _table_of(column: Column) -> Table | TableAlias:
    """The table a milestoning or view column is a column of; for a query that a class is mapped to, the query."""
    assert isinstance(column.table, (Table, TableAlias)), f"Column {column.name} has no table"
    return column.table


def _processing_snapshot(mc: SingleProcessingDatetimeColumn, join_node: 'JoinTreeNodeOperation | None') -> DateTimeAttribute:
    column = mc.processing_datetime_column
    return DateTimeAttribute('processing_datetime', column.name, column.type, _table_of(column), join_node)


def _processing_interval(mc: ProcessingTemporalColumns, join_node: 'JoinTreeNodeOperation | None') -> tuple[DateTimeAttribute, DateTimeAttribute]:
    """The start and the end of the processing range of the table, read through the step."""
    start, end = mc.start_at_column, mc.end_at_column
    return (DateTimeAttribute('start_at', start.name, start.type, _table_of(start), join_node),
            DateTimeAttribute('end_at', end.name, end.type, _table_of(end), join_node))


def _business_interval(mc: BusinessDateRangeColumns, join_node: 'JoinTreeNodeOperation | None') -> tuple[DateAttribute, DateAttribute]:
    """The start and the end of the business range of the table, read through the step."""
    start, end = mc.business_date_from_column, mc.business_date_to_column
    return (DateAttribute('business_date_from', start.name, start.type, _table_of(start), join_node),
            DateAttribute('business_date_to', end.name, end.type, _table_of(end), join_node))


def _business_date(mc: SingleBusinessDateColumn, join_node: 'JoinTreeNodeOperation | None') -> DateAttribute:
    column = mc.business_date_column
    return DateAttribute('business_date', column.name, column.type, _table_of(column), join_node)


def _processing_predicate(mc: MilestoningColumns, processing_datetime: datetime.datetime | datetime.date | None,
                          join_node: 'JoinTreeNodeOperation | None') -> Condition | None:
    """The table's processing range contains the processing time, or its processing snapshot column equals it."""
    if processing_datetime is None:
        return None
    if isinstance(mc, SingleProcessingDatetimeColumn):
        return _processing_snapshot(mc, join_node) == processing_datetime
    if not isinstance(mc, ProcessingTemporalColumns):
        return None
    start_at, end_at = _processing_interval(mc, join_node)
    return LogicalOperation(start_at <= processing_datetime, LogicalOperator.AND, _open_end_clause(end_at, processing_datetime, mc.processing_infinite_datetime))


def _processing_range_predicate(mc: MilestoningColumns, processing_from: datetime.datetime | datetime.date,
                                processing_to: datetime.datetime | datetime.date,
                                join_node: 'JoinTreeNodeOperation | None') -> Condition | None:
    """The table's processing range overlaps the processing range, or its processing snapshot column is within it."""
    if isinstance(mc, SingleProcessingDatetimeColumn):
        snapshot = _processing_snapshot(mc, join_node)
        return LogicalOperation(snapshot >= processing_from, LogicalOperator.AND, snapshot <= processing_to)
    if not isinstance(mc, ProcessingTemporalColumns):
        return None
    start_at, end_at = _processing_interval(mc, join_node)
    return LogicalOperation(start_at <= processing_to, LogicalOperator.AND, _open_end_clause(end_at, processing_from, mc.processing_infinite_datetime))


def _business_predicate(mc: MilestoningColumns, business_date: datetime.date | None,
                        join_node: 'JoinTreeNodeOperation | None') -> Condition | None:
    """The table's business range contains the business date, or its business date column equals it."""
    if business_date is None:
        return None
    if isinstance(mc, BusinessDateRangeColumns):
        date_from, date_to = _business_interval(mc, join_node)
        return LogicalOperation(date_from <= business_date, LogicalOperator.AND, _open_end_clause(date_to, business_date, mc.business_infinite_datetime))
    if isinstance(mc, SingleBusinessDateColumn):
        return _business_date(mc, join_node) == business_date
    return None


def _business_range_predicate(mc: MilestoningColumns, business_date_from: datetime.date | None,
                              business_date_to: datetime.date | None,
                              join_node: 'JoinTreeNodeOperation | None') -> Condition | None:
    """The table's business range overlaps the business date range, or its business date column is within it."""
    if business_date_from is None or business_date_to is None:
        return None
    if isinstance(mc, BusinessDateRangeColumns):
        date_from, date_to = _business_interval(mc, join_node)
        return LogicalOperation(date_from <= business_date_to, LogicalOperator.AND, _open_end_clause(date_to, business_date_from, mc.business_infinite_datetime))
    if isinstance(mc, SingleBusinessDateColumn):
        business_att = _business_date(mc, join_node)
        return LogicalOperation(business_att >= business_date_from, LogicalOperator.AND, business_att <= business_date_to)
    return None


def build_milestoning_filter_operation_for_date_range(
        business_date_from: datetime.date | None, business_date_to: datetime.date | None,
        processing_datetime: datetime.datetime | datetime.date | None,
        table: MilestonedTable | TableAlias, join_node: 'JoinTreeNodeOperation | None' = None,
        processing_datetime_to: datetime.datetime | datetime.date | None = None) -> 'Condition | None':
    """Like build_milestoning_filter_operation but applies a business-date range filter.

    For BusinessDateRangeColumns the range uses interval overlap:
        business_date_from_col <= business_date_to AND business_date_to_col > business_date_from
    For single-date columns:
        business_date >= business_date_from AND business_date <= business_date_to
    Processing-date filtering is point-in-time (unchanged from the normal path), unless ``processing_datetime_to`` is
    given: then ``processing_datetime`` to ``processing_datetime_to`` is a range, which a processing range overlaps and
    a processing snapshot column is within.
    """
    mc = milestoning_columns_of(table)
    assert mc is not None, f"{table.name} is not milestoned"
    if processing_datetime is not None and processing_datetime_to is not None:
        processing = _processing_range_predicate(mc, processing_datetime, processing_datetime_to, join_node)
    else:
        processing = _processing_predicate(mc, processing_datetime, join_node)
    return _and_all([processing, _business_range_predicate(mc, business_date_from, business_date_to, join_node)])


def build_milestoning_filter_operation(business_date: datetime.date | None,
                                       processing_datetime: datetime.datetime | datetime.date | None,
                                       table: MilestonedTable | TableAlias,
                                       join_node: 'JoinTreeNodeOperation | None' = None) -> 'Condition | None':
    """The milestoning filter for a point in time: the processing range, then the business range, ANDed together. The relation is a
    milestoned table, or a query that a class is mapped to with a milestoning scheme."""
    #TODO this should not reference attribute
    mc = milestoning_columns_of(table)
    assert mc is not None, f"{table.name} is not milestoned"
    return _and_all([_processing_predicate(mc, processing_datetime, join_node),
                     _business_predicate(mc, business_date, join_node)])


def _milestoning_filter(table: MilestonedTable | TableAlias, business_date: datetime.date | None, business_date_to: datetime.date | None,
                        processing_datetime: datetime.datetime | datetime.date | None,
                        processing_datetime_to: datetime.datetime | datetime.date | None,
                        join_node: 'JoinTreeNodeOperation | None' = None) -> 'Condition | None':
    """The milestoning filter of the table for the dates: a point in time on each axis, or a range on the axis given an end."""
    if business_date_to is not None or processing_datetime_to is not None:
        return build_milestoning_filter_operation_for_date_range(business_date, business_date_to, processing_datetime, table, join_node,
                                                                 processing_datetime_to=processing_datetime_to)
    return build_milestoning_filter_operation(business_date, processing_datetime, table, join_node)


def _build_join_kwargs_filter(node, filter_kwargs: dict, filter_column_map: dict) -> Condition:
    """Translate raw property-equality kwargs into a relational filter for a join node.

    ``filter_column_map`` maps property IDs to ``(col_name, col_type, table)`` tuples.
    Multiple kwargs are combined with AND.  Raises ``ValueError`` for unknown keys.
    """
    import decimal
    ops = []
    for key, value in filter_kwargs.items():
        if key not in filter_column_map:
            raise ValueError(f"Unknown property '{key}' — valid properties are: {sorted(filter_column_map)}")
        col_name, col_type, table = filter_column_map[key]
        col = ColumnWithJoin(Column(col_name, col_type, table), node)  # table: the relation the column is of
        if isinstance(value, bool):
            const = BooleanConstantOperation(value)
        elif isinstance(value, int):
            const = IntegerConstantOperation(value)
        elif isinstance(value, float):
            const = DoubleConstantOperation(value)
        elif isinstance(value, decimal.Decimal):
            const = DecimalConstantOperation(value)
        elif isinstance(value, datetime.datetime):
            const = DateTimeConstantOperation(value)
        elif isinstance(value, datetime.date):
            const = DateConstantOperation(value)
        else:
            const = StringConstantOperation(str(value))
        ops.append(ComparisonOperation(col, ComparisonOperator.EQUAL, const))
    return cast(Condition, _and_all(ops))


class _AsColumns:
    """A query with each ``Attribute`` in it read as the ``ColumnWithJoin`` it is, so that the planner reads columns in one form. The finder API
    hands over attributes, which also carry a display name and the methods of a column; the same attribute is the same column reference each time
    it is met. A column of the select that is an attribute keeps the name it is shown under (its display name) as an ``Alias``."""

    def __init__(self) -> None:
        self.__seen: dict[int, ColumnWithJoin] = {}

    def __column(self, op: Any):
        if isinstance(op, Attribute):
            if id(op) not in self.__seen:
                self.__seen[id(op)] = op._column_with_join()
            return self.__seen[id(op)]
        return None

    def element(self, op: Any) -> Any:
        return map_operation(op, self.__column)

    def column(self, column: RelationalOperationElement) -> RelationalOperationElement:
        return Alias(self.element(column), column.display_name()) if isinstance(column, Attribute) else self.element(column)

    def query(self, query: QuerySpecification) -> QuerySpecification:
        read = copy.copy(query)
        read.columns = [self.column(column) for column in query.columns]
        read.filter = self.element(query.filter)
        read.group_by = [self.element(each) for each in query.group_by]
        read.having = self.element(query.having) if query.having is not None else None
        if isinstance(query, OrderedQuerySpecification):
            cast(OrderedQuerySpecification, read).order_by = [self.element(each) for each in query.order_by]
        read.join_filters = {key: self.element(each) for key, each in query.join_filters.items()}
        if query.as_of is not None and query.as_of.filter is not None:
            read.as_of = dataclasses.replace(query.as_of, filter=self.element(query.as_of.filter))
        return read


def collect_required_joins(op: RelationalOperationElement | None, required_joins: dict,
                            node_refs: dict | None = None,
                            resolve: Callable[[ColumnWithJoin], tuple[Column, JoinTreeNodeOperation | None]] | None = None):
    """Walk an operation tree collecting the JoinTreeNodeOperations it depends on.

    When ``node_refs`` is provided, also records — per node id — every ColumnWithJoin
    that references that node, so callers can decide whether *all* references to a node can be
    satisfied by an embedded (join-less) alternate (see _compute_elidable_nodes).

    ``resolve`` gives the (column, step) a reference is actually read through, as a generator does that has left out a join for
    its embedded alternate; without it, a reference is read through its own step.
    """
    if op is None:
        return
    if isinstance(op, ColumnWithJoin):
        parent = resolve(op)[1] if resolve is not None else op.parent
        if parent is not None:
            required_joins[id(parent)] = parent
            if node_refs is not None:
                node_refs.setdefault(id(parent), []).append(op)
    elif isinstance(op, (ExistsOperation, NotExistsOperation)):
        # The join must be constrained like any other. It isn't recorded in node_refs: it is not an
        # attribute reference, so it doesn't affect whether other references to the node can be embedded.
        required_joins[id(op.node)] = op.node
    elif not isinstance(op, RelationExistsOperation):  # that one reads its own relation: what it reads of the row is written inside it
        for part in _operation_parts(op):
            collect_required_joins(part, required_joins, node_refs, resolve)


def _compute_elidable_nodes(node_refs: dict) -> set:
    """Return the ids of join-tree nodes where every reference has a usable embedded alternate.

    A ColumnWithJoin built without an ``embedded`` alternate (e.g. a milestoning column,
    or a raw filter kwarg column) forces the join to stay for every reference to that node —
    "if one projected property isn't embedded, take all of them from the join instead".
    """
    elidable = set()
    for node_id, refs in node_refs.items():
        if refs and all(ref.embedded is not None for ref in refs):
            elidable.add(node_id)
    return elidable


def _required_joins(query: QuerySpecification, node_refs: dict | None = None) -> dict:
    """Join-tree nodes the query's expressions read through, keyed by node id."""
    required_joins: dict = {}
    for expression in _AsColumns().query(query).expressions():
        collect_required_joins(expression, required_joins, node_refs)
    return required_joins


def _joined_nodes(query: QuerySpecification) -> list[JoinTreeNodeOperation]:
    """Every join the query needs, ancestors first.

    The SQL generator joins a node's ancestors whenever it joins the node, so each of them needs its
    join filter set too, not only the nodes an expression refers to directly.
    """
    ordered: dict = {}
    for node in _required_joins(query).values():
        for step in reversed(list(node.ancestors(include_self=True))):
            ordered.setdefault(id(step), step)
    return list(ordered.values())


def stores_read(query: QuerySpecification) -> list[str]:
    """The names of the data stores of the tables a query reads, in the order they are first met: its table, the relations it joins, and those its
    expressions read through. A table made by hand, outside a mapping, has none."""
    found: list[str] = []
    relations = [query.table, *(join.table for join in query.joins), *(node.join.table for node in _joined_nodes(query))]
    for relation in relations:
        for store in stores_of(relation):
            if store not in found:
                found.append(store)
    return found


def _apply_join_filters(query: QuerySpecification,
                        milestoning_condition: Callable[[JoinTreeNodeOperation], Condition | None]) -> None:
    """Set ``query.join_filters`` to each joined node's ON-clause condition: the join's own fixed filter and its raw
    kwargs filter ANDed with ``milestoning_condition(node)``.

    Join objects are shared between queries, so the conditions are kept on the query and the join is not modified.
    """
    read = _AsColumns().query(query)
    query.join_filters = {}
    for node in _joined_nodes(read):
        parts = []
        if node.join.filter is not None:
            parts.append(node.join.filter)
        if node.join.filter_kwargs:
            parts.append(_build_join_kwargs_filter(node, node.join.filter_kwargs, node.join.filter_column_map))
        milestoned = milestoning_condition(node)
        if milestoned is not None:
            parts.append(milestoned)
        combined = _and_all(parts)
        if combined is not None:
            query.join_filters[id(node)] = combined


def _exists_only_nodes(query: QuerySpecification) -> list[JoinTreeNodeOperation]:
    """The to-many steps the query reaches only to ask whether a row exists (``exists`` or ``not_exists``).

    Joining such a step repeats the parent once per matching row. A step the query also reads a value through is left as a
    join: those values are one row per child, and the existence then holds for a child with those values. Nor can a step
    stand for a query when a step below it is reached through it, or when its join has a filter object of its own, whose
    columns are not known to be the table's. A step given property values, as in ``product(id=2)``, can: they are
    conditions on the table. A to-one step cannot repeat a row, so it stays a join.
    """
    required: dict = {}
    node_refs: dict = {}
    expressions = list(query.expressions())
    having = query.having
    if having is not None:
        expressions.append(having)
    for expression in expressions:
        collect_required_joins(expression, required, node_refs)
    ancestors = {id(above) for node in required.values() for above in node.ancestors()}
    return [node for node in required.values()
            if node.many and id(node) not in node_refs and id(node) not in ancestors
            and node.join.filter is None]


def _apply_sub_selects(query: QuerySpecification, business_date: datetime.date | None,
                       business_date_to: datetime.date | None,
                       processing_datetime: datetime.datetime | datetime.date | None,
                       processing_datetime_to: datetime.datetime | datetime.date | None = None) -> None:
    """Set ``query.sub_selects``: for each step only asked the existence of, ``SELECT DISTINCT <join column> FROM <its
    table>`` with the table's milestoning at the dates the step uses. Distinct on the join column makes it at most one
    row for a parent, however many rows of the table match. Property values the step was given are conditions of the
    query, on the table's own columns."""
    read = _AsColumns().query(query)
    query.sub_selects = {}
    required: dict = {}
    node_refs: dict = {}
    for expression in [*read.expressions(), *([read.having] if read.having is not None else [])]:
        collect_required_joins(expression, required, node_refs)
    for node in _exists_only_nodes(read):
        first = _step_that_stands_for_the_path(node, required, node_refs)
        if first is not node:
            query.sub_selects[id(first)] = _path_sub_select(first, node, business_date, business_date_to, processing_datetime, processing_datetime_to)
            continue
        key = node.join.keys()[1]
        right = Column(key.name, key.type, node.join.table, primary_key=key.primary_key)  # of the table, not of an alias of it
        bd, bd_to, pdt, pdt_to = _dates_for_node(node, business_date, business_date_to, processing_datetime,
                                                 processing_datetime_to)
        values = node.join.filter_kwargs
        condition = _build_join_kwargs_filter(None, values, node.join.filter_column_map) if values else NoOperation()
        query.sub_selects[id(node)] = build_query_specification(
            bd, pdt, [Alias(right, right.name)], node.join.table, condition, business_date_to=bd_to, distinct=True,
            processing_datetime_to=pdt_to)
    for node in _filters_reading_through_steps(read):
        query.sub_selects[id(node)] = _filter_sub_select(read, node, business_date, business_date_to, processing_datetime,
                                                         processing_datetime_to)


def _step_that_stands_for_the_path(node: JoinTreeNodeOperation, required: dict, node_refs: dict) -> JoinTreeNodeOperation:
    """The step whose query is the existence of ``node``, which is ``node`` itself unless it is reached through tables on the way.

    A path through tables that no class is mapped to has a step with no name for each of them, and the step that reaches the class has one. Asking
    only whether the class has a row repeats the parent once for each row of the first table on the way, so the existence is asked of that table,
    the steps below it moving into its query, as a join tree that is pruned at an ``exists`` has its children in the subquery. The steps on the way
    are left in the query when something else reads through them, or one has a filter of its own."""
    first = node
    for above in node.ancestors():
        if above.join.name or above.join.filter is not None or above.join.filter_kwargs or id(above) in node_refs:
            break
        if any(other is not node and any(step is above for step in other.ancestors()) for other in required.values()):
            break
        first = above
    return first


def _path_sub_select(first: JoinTreeNodeOperation, node: JoinTreeNodeOperation, business_date: datetime.date | None,
                     business_date_to: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                     processing_datetime_to: datetime.datetime | datetime.date | None) -> OrderedQuerySpecification:
    """``SELECT DISTINCT <the join column of the first table on the way> FROM <that table> <the steps below it> WHERE <the class has a row>``: the query of
    the existence of ``node`` when it is reached through tables on the way. The steps below the first are the root's, as in ``_filter_sub_select``."""
    rerooted: dict = {}

    def below(old: JoinTreeNodeOperation) -> JoinTreeNodeOperation:
        if id(old) not in rerooted:
            above = None if old.parent is first else below(cast(JoinTreeNodeOperation, old.parent))
            rerooted[id(old)] = JoinTreeNodeOperation(old.join, above, old.many, old.optional, old.business_date, old.processing_datetime)
        return rerooted[id(old)]

    key = first.join.keys()[1]
    right = Column(key.name, key.type, first.join.table, primary_key=key.primary_key)  # of the table, not of an alias of it
    condition: Condition = IsNotNullOperation(ColumnWithJoin(node.join.keys()[1], below(node)))  # the values it was given are in the ON of its join
    bd, bd_to, pdt, pdt_to = _dates_for_node(first, business_date, business_date_to, processing_datetime, processing_datetime_to)
    return build_query_specification(bd, pdt, [Alias(right, right.name)], first.join.table, condition, business_date_to=bd_to, distinct=True,
                                     processing_datetime_to=pdt_to)


def _filters_reading_through_steps(query: QuerySpecification) -> list[JoinTreeNodeOperation]:
    """The steps whose filter reads through a step below them (the region of a location the filter is on). The condition cannot
    be in the ON of the step's join, as the step below is joined from it and so after it: the step is read from a query of its own, in
    which that step is joined and the condition is the WHERE."""
    nodes = []
    for node in _joined_nodes(query):
        if node.join.filter is None:
            continue
        read: dict = {}
        collect_required_joins(node.join.filter, read)
        if any(above is node for below in read.values() for above in below.ancestors()):
            nodes.append(node)
    return nodes


def _filter_sub_select(query: QuerySpecification, node: JoinTreeNodeOperation, business_date: datetime.date | None,
                       business_date_to: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                       processing_datetime_to: datetime.datetime | datetime.date | None) -> OrderedQuerySpecification:
    """``SELECT [DISTINCT] <the columns the query reads of the step> FROM <its table> <the steps its filter reads through> WHERE <its filter>``.

    The columns are the ones the join to it is made on, the ones the query reads through it, and the ones the steps below it are
    joined on. In the query the step reads its filter from, the step is the root and the steps below it have no parent above it."""
    table = node.join.table
    steps: dict = {}

    def own(column: Column) -> Column:
        """The column of the table itself, as the query that reads the table names it."""
        return Column(column.name, column.type, table, primary_key=column.primary_key, nullable=column.nullable)

    def step_of(old: JoinTreeNodeOperation) -> JoinTreeNodeOperation:
        if id(old) not in steps:
            assert old.parent is not None, "A step below the step has a step above it"
            above = None if old.parent is node else step_of(old.parent)
            steps[id(old)] = JoinTreeNodeOperation(old.join, above, old.many, old.optional, old.business_date,
                                                   old.processing_datetime)
        return steps[id(old)]

    def reroot_column(op: Any) -> Any:
        if not isinstance(op, ColumnWithJoin):
            return None
        column, parent = op.column, op.parent
        if parent is node:
            return own(column)
        if parent is None or not _is_below(parent, node):
            raise NotImplementedError(
                f"A filter of a step that reads through another step reads only that step and the steps below it, not {column.name}")
        return ColumnWithJoin(column, step_of(parent))

    def reroot(op: Any) -> Any:
        return map_operation(op, reroot_column)

    read: dict = {}
    refs: dict = {}
    expressions = list(query.expressions())
    if query.having is not None:
        expressions.append(query.having)
    for other in _joined_nodes(query):
        if other is not node and other.join.filter is not None:
            expressions.append(other.join.filter)
    for expression in expressions:
        collect_required_joins(expression, read, refs)
    columns: dict = {}
    for column in node.join.columns():
        if node.join.is_target(column):
            columns.setdefault(column.name, column)
    for ref in refs.get(id(node), []):
        columns.setdefault(ref.column.name, ref.column)
    for below in read.values():
        if below.parent is node:
            for column in below.join.columns():
                if not below.join.is_target(column):
                    columns.setdefault(column.name, column)
    selected = [Alias(own(column), column.name) for column in columns.values()]
    # a step the query only asks the existence of: the columns are the join columns, so a parent with several rows that hold is one row
    only_asked = not refs.get(id(node)) and not any(below.parent is node for below in read.values())
    condition: Condition = reroot(node.join.filter)
    if node.join.filter_kwargs:
        condition = LogicalOperation(condition, LogicalOperator.AND,
                                     _build_join_kwargs_filter(None, node.join.filter_kwargs, node.join.filter_column_map))
    bd, bd_to, pdt, pdt_to = _dates_for_node(node, business_date, business_date_to, processing_datetime, processing_datetime_to)
    return build_query_specification(bd, pdt, selected, table, condition, business_date_to=bd_to, processing_datetime_to=pdt_to,
                                     distinct=only_asked)


def _is_below(step: JoinTreeNodeOperation | None, node: JoinTreeNodeOperation) -> bool:
    return step is not None and any(above is node for above in step.ancestors(include_self=True))


def _dates_for_node(node: JoinTreeNodeOperation, business_date: datetime.date | None,
                    business_date_to: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                    processing_datetime_to: datetime.datetime | datetime.date | None = None):
    """The business date, its range end, the processing time and its range end for the table a step reaches.

    A step uses the dates it was given, else those of the nearest step above it that was given any, else the query's.
    Each axis is taken separately, and a date given to a step is a point in time, so it ends any range the query asked
    for on that axis.
    """
    explicit_business = explicit_processing = None
    for step in node.ancestors(include_self=True):
        if explicit_business is None:
            explicit_business = step.business_date
        if explicit_processing is None:
            explicit_processing = step.processing_datetime
    if explicit_business is not None:
        business_date, business_date_to = explicit_business, None
    if explicit_processing is not None:
        processing_datetime, processing_datetime_to = explicit_processing, None
    return business_date, business_date_to, processing_datetime, processing_datetime_to


def _relation_key(relation: Any) -> Any:
    """A relation by its name, as ``same_relation`` says tables and aliases are the same, and any other relation only by itself."""
    return ("named", relation.qualified_name) if isinstance(relation, NamedRelation) else ("other", id(relation))


def _operand_key(op: Any) -> Any:
    """What a condition of a join says, apart from the objects that say it, for the parts that the joins of a mapping are made of: a column
    is its name, type and relation, a comparison and a combination are theirs over their operands. Any other part is only itself."""
    if isinstance(op, Column):
        return ("column", op.name, op.type, _relation_key(op.owner_relation))
    if isinstance(op, ComparisonOperation):
        return ("comparison", op.operator, _operand_key(op.left), _operand_key(op.right))
    if isinstance(op, LogicalOperation):
        return ("logical", op.operator, _operand_key(op.left), _operand_key(op.right))
    value = getattr(op, "value", None) if isinstance(op, ConstantOperation) else None
    if isinstance(value, (str, int, float, bool, decimal.Decimal, datetime.date)):
        return ("constant", type(op).__name__, value)
    return ("other", id(op))


def _step_key(step: JoinTreeNodeOperation) -> Any:
    """What a step is, apart from the step above it: the join it makes and the dates it was given. Two steps with the same are one step.
    A join that is filtered, or given values to filter by that cannot be compared, is only itself."""
    join = step.join
    try:
        values = tuple(sorted((name, type(value).__name__, value) for name, value in join.filter_kwargs.items()))
        hash(values)
    except TypeError:
        return ("step", id(step))
    if join.filter is not None:
        return ("step", id(step))
    return (join.name, join.kind, _relation_key(join.target), _operand_key(join.operation), values, step.many, step.optional,
            step.business_date, step.processing_datetime)


class _Steps:
    """The steps a query reads through, one for each that says the same: a navigation written twice with the same dates and values reaches the
    same rows, so what is read of it, and what is asked of it, comes from one join, as when it is held in a variable and read twice. The step is
    the first one of those that say the same, so a query that has no two steps that do is read as it is."""

    def __init__(self) -> None:
        self.__steps: dict = {}

    def of(self, step: JoinTreeNodeOperation | None) -> JoinTreeNodeOperation | None:
        if step is None:
            return None
        above = self.of(step.parent)
        key = (id(above), _step_key(step))
        if key not in self.__steps:
            self.__steps[key] = step if above is step.parent else JoinTreeNodeOperation(
                step.join, above, step.many, step.optional, step.business_date, step.processing_datetime)
        return self.__steps[key]

    def rewrite(self, op: Any) -> Any:
        """``op`` with each column, existence check and attribute in it read through the step that stands for its own."""
        return map_operation(op, self.__step)

    def __step(self, op: Any) -> Any:
        if isinstance(op, Attribute):
            return op.on_steps(self.of)
        if isinstance(op, ColumnWithJoin):
            step = self.of(op.parent)
            embedded = self.__step(op.embedded) if op.embedded is not None else None
            if step is op.parent and embedded is op.embedded:
                return op
            return ColumnWithJoin(op.column, step, embedded=embedded, optional=op._optional)
        if isinstance(op, (ExistsOperation, NotExistsOperation)):
            step = self.of(op.node)
            return op if step is op.node else type(op)(step)
        return None


def build_query_specification(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                         columns: Sequence[RelationalOperationElement], table: Relation, op: Condition,
                         order_by: list[SortOperation] | None = None, group_by: list | None = None,
                         limit: int | None = None, business_date_to: datetime.date | None = None,
                         distinct: bool = False, offset: int | None = None,
                         having: Condition | None = None,
                         processing_datetime_to: datetime.datetime | datetime.date | None = None) -> OrderedQuerySpecification:
    """The query for the rows asked of ``table``, as of the dates. ``filter`` of the query is the ``op`` that was asked, and what the
    dates add to it, by the milestoning of the table, is ``as_of.filter``."""
    as_of = None
    if milestoning_columns_of(table) is not None:
        assert isinstance(table, (MilestonedTable, TableAlias))
        as_of = _milestoning_filter(table, business_date, business_date_to, processing_datetime, processing_datetime_to)

    steps = _Steps()
    columns = [steps.rewrite(column) for column in columns]
    op = steps.rewrite(op)
    order_by = [steps.rewrite(each) for each in order_by] if order_by else order_by
    group_by = [steps.rewrite(each) for each in group_by] if group_by else group_by
    having = steps.rewrite(having) if having is not None else None

    per_root = _PerRootAggregates(table, [*columns, *([having] if having is not None else []), *(order_by or [])],
                                  (business_date, business_date_to, processing_datetime, processing_datetime_to))
    columns = [per_root.rewrite(column) for column in columns]
    having = per_root.rewrite(having) if having is not None else None
    order_by = [per_root.rewrite(each) for each in order_by] if order_by else order_by
    query = OrderedQuerySpecification(columns, op, order_by or [], group_by or [], limit, table, distinct, offset, having)
    query.as_of = AsOf(business_date, business_date_to, processing_datetime, processing_datetime_to, as_of)
    _derive_joins(query)
    return query


class _PerRootAggregates:
    """The aggregates of aggregates of a query, which are worked out in two steps: the inner aggregate for each row of the root, and the outer
    one over the groups of the query. ``employees().age().sum().average()`` is the average, over the groups, of each firm's sum of its employees' ages.

    The inner aggregates are read from a query of their own, ``SELECT <key>, <the aggregates> FROM <the root> <the steps they read> GROUP BY <key>``.
    The root is joined to it on its key, as it is joined to any relation: the join's target is that query under a name. The outer aggregate then reads
    a column of the query through that step, so it is not repeated by the steps the query reads another way."""

    def __init__(self, table: Relation, expressions: Sequence[Any],
                 dates: tuple[datetime.date | None, datetime.date | None, datetime.datetime | datetime.date | None,
                              datetime.datetime | datetime.date | None]):
        self.alias: TableAlias | None = None
        self.node: JoinTreeNodeOperation | None = None
        self.names: dict = {}  # the name each inner aggregate has in the query that reads it, by what the aggregate is
        inner: dict = {}
        for expression in expressions:
            for aggregate in _aggregates_of_aggregates(expression):
                inner.setdefault(_aggregate_key(aggregate.element), aggregate.element)
        if not inner:
            return
        if not isinstance(table, Table) or len(table.primary_key) != 1:
            raise NotImplementedError("An aggregate of an aggregate is read for each row of a table with one primary key column")
        key = table.primary_key[0]
        self.names = {each: "aggCol" if i == 0 else f"aggCol_{i}" for i, each in enumerate(inner)}
        selected = [Alias(key, key.name)] + [Alias(aggregate, self.names[each]) for each, aggregate in inner.items()]
        business_date, business_date_to, processing_datetime, processing_datetime_to = dates
        query = build_query_specification(business_date, processing_datetime, selected, table, NoOperation(), group_by=[key],
                                          business_date_to=business_date_to, processing_datetime_to=processing_datetime_to)
        columns = [(key.name, key.type)] + [(self.names[each], _column_type(aggregate)) for each, aggregate in inner.items()]
        self.alias = TableAlias(query, "per_root", columns)
        join = JoinOperation("per_root", self.alias, ComparisonOperation(key, ComparisonOperator.EQUAL, self.alias.column(key.name, key.type)),
                             JoinKind.LEFT)
        self.node = JoinTreeNodeOperation(join, None, False, True)

    def rewrite(self, op: Any) -> Any:
        """``op`` with each aggregate of an aggregate reading the inner one as a column of the step to its query."""
        if self.alias is None:
            return op
        return map_operation(op, self.__read_inner)

    def __read_inner(self, op: Any) -> Any:
        if not _is_aggregate_of_aggregate(op):
            return None
        assert self.alias is not None
        copied = copy.copy(op)
        inner = op.element
        copied.element = ColumnWithJoin(self.alias.column(self.names[_aggregate_key(inner)], _column_type(inner)), self.node)
        return copied


def _is_aggregate_of_aggregate(op: Any) -> bool:
    return isinstance(op, AggregateOperation) and isinstance(op.element, AggregateOperation) and op.window is None


def _aggregates_of_aggregates(op: Any) -> list[AggregateOperation]:
    """The aggregates in ``op`` of an aggregate."""
    if _is_aggregate_of_aggregate(op):
        return [op]
    return [found for part in _operation_parts(op) for found in _aggregates_of_aggregates(part)]


def _aggregate_key(op: RelationalOperationElement) -> tuple:
    """What an aggregate is, to tell the same one from another: its operator and separator, and what it reads, by step and column."""
    if isinstance(op, AggregateOperation):
        return ("aggregate", op.operator, op.separator, tuple(_aggregate_key(each.column) for each in op.order_by), _aggregate_key(op.element))
    if isinstance(op, ColumnWithJoin):
        return ("column", id(op.parent), op.column.name)
    return ("other", id(op))


def _derive_joins(query: QuerySpecification) -> None:
    """What the joins a query needs add to it, from the columns it reads and the dates it reads them as of: the ON conditions of the
    joins, and the queries that stand for the steps it only asks the existence of. A step folded into a query can read another join."""
    as_of = query.as_of or AsOf()

    def milestoning_condition(node):
        if milestoning_columns_of(node.join.table) is None:
            return None
        assert isinstance(node.join.table, (MilestonedTable, TableAlias))
        bd, bd_to, pdt, pdt_to = _dates_for_node(node, as_of.business_date, as_of.business_date_to, as_of.processing_datetime,
                                                 as_of.processing_datetime_to)
        return _milestoning_filter(node.join.table, bd, bd_to, pdt, pdt_to, node)

    _apply_join_filters(query, milestoning_condition)
    _apply_sub_selects(query, as_of.business_date, as_of.business_date_to, as_of.processing_datetime, as_of.processing_datetime_to)


_NUMBER_TYPES = {int: "BIGINT", float: "DOUBLE", decimal.Decimal: "DECIMAL"}


_CONSTANT_TYPES = {
    IntegerConstantOperation: "BIGINT", DoubleConstantOperation: "DOUBLE", StringConstantOperation: "VARCHAR",
    DateConstantOperation: "DATE", DateTimeConstantOperation: "TIMESTAMP", DecimalConstantOperation: "DECIMAL",
    BooleanConstantOperation: "BOOLEAN", IntervalConstantOperation: "INTERVAL",
    CurrentDateOperation: "DATE", CurrentTimestampOperation: "TIMESTAMP",
}


def _column_name(element: RelationalOperationElement) -> str:
    """The name a column of a result has for the step after it: the name it was given, or its display name in snake_case
    (as a view names its columns)."""
    if isinstance(element, Alias):
        return element.name
    if isinstance(element, Attribute) and isinstance(element.column().owner, TableAlias):
        return element.column().name  # a column that a result already named: it keeps that name
    return to_snake_case(display_alias(element))


def _column_type(element: RelationalOperationElement) -> str:
    """The database type of what a result column holds, so a query over the result can compare it as that type."""
    if isinstance(element, Alias):
        return _column_type(element.element)
    if isinstance(element, QuerySpecification):  # a query that is a value has one column, and is of its type
        assert len(element.columns) == 1, "A query is a value when it has one column"
        return _column_type(element.columns[0])
    if isinstance(element, Attribute):
        return element.column().type
    if isinstance(element, ColumnWithJoin):
        return element.column.type
    if isinstance(element, TableAliasColumn):  # a column of a query being written: the type of the column it is
        return element.column.type
    if isinstance(element, Column):
        return element.type
    if isinstance(element, CountAllOperation):
        return "BIGINT"
    if isinstance(element, IntervalOperation):  # before the number kinds: it is arithmetic's subclass, but not a number
        return "INTERVAL"
    # a number of a known kind: an integer, double or decimal arithmetic result, function, aggregate or constant
    kind = getattr(element, "_number_kind", None)
    if kind in _NUMBER_TYPES:
        return _NUMBER_TYPES[kind]
    if isinstance(element, AggregateOperation):
        if element.operator in (AggregateOperator.COUNT, AggregateOperator.COUNT_DISTINCT):
            return "BIGINT"
        if element.operator == AggregateOperator.STRING_AGG:
            return "VARCHAR"
        if element.operator in (AggregateOperator.MIN, AggregateOperator.MAX, AggregateOperator.SUM, AggregateOperator.PERCENTILE_DISC):
            return _column_type(element.element)
        if element.operator in (AggregateOperator.BOOL_AND, AggregateOperator.BOOL_OR):
            return "BOOLEAN"
        return "DOUBLE"
    if isinstance(element, WindowFunctionOperation):
        if element.function in (WindowFunction.CUME_DIST, WindowFunction.PERCENT_RANK):
            return "DOUBLE"
        return _column_type(element.element) if element.element is not None else "BIGINT"
    if isinstance(element, ConstantOperation):
        return _CONSTANT_TYPES.get(type(element), "VARCHAR")
    if isinstance(element, CaseOperation):
        return _column_type(element.then)
    if isinstance(element, (ConcatOperation, StringFunctionOperation)):
        return "VARCHAR"
    if isinstance(element, (DateExtractOperation, DateDiffOperation)):
        return "BIGINT"
    if isinstance(element, DateTruncOperation):  # written as CAST(DATE_TRUNC(...) AS DATE): a date, of a date or a datetime
        return "DATE"
    if isinstance(element, DateArithmeticOperation):
        return _column_type(element.element)
    if isinstance(element, ScalarFunctionOperation):  # an untyped one, such as fill_null: what it is applied to
        return _column_type(element.element)
    if isinstance(element, ArithmeticOperation):  # one of unknown kind
        return "DOUBLE"
    if _is_condition(element):  # a comparison, a test for null, an IN ...: true or false
        return "BOOLEAN"
    return "VARCHAR"


def column_types(columns: Sequence) -> list[str]:
    """The database type (``INT``, ``VARCHAR``, ``BOOLEAN``, ...) of each result column of a query, for an engine whose driver does not give them back
    (Oracle returns a boolean as the number 1 or 0)."""
    return [_column_type(c) for c in columns]


def _sort_target(sort_op: SortOperation) -> tuple:
    """What a sort orders by: a column and the joins to reach it. Any other expression, such as an aggregate, is its
    own target, so sorting by an expression again adds a sort."""
    column = sort_op.column
    if isinstance(column, Alias):
        return ("alias", column.name)
    if not isinstance(column, ColumnWithJoin):
        return ("expression", id(column))
    joins = tuple(step.join.name for step in column.parent.ancestors(include_self=True)) if column.parent is not None else ()
    return column.column.owner_name, column.column.name, joins


def _column_of(element) -> 'Column | None':
    """The column an attribute, or a column reached through joins, reads; none for any other expression."""
    if isinstance(element, Attribute):
        return element.column()
    if isinstance(element, ColumnWithJoin):
        return element.column
    return None


def display_columns(columns: Sequence) -> list[Alias]:
    """The columns of a query that something reads from, each under the name that reads it."""
    return [c if isinstance(c, Alias) else Alias(c, _column_name(c)) for c in columns]


def labelled(query: QuerySpecification) -> QuerySpecification:
    """The query as something reads from it: its columns under the names that read them."""
    result = copy.copy(query)
    result.columns = display_columns(query.columns)
    return result


relation_numbers = itertools.count(1)


# A SELECT applies DISTINCT, then the order, then the offset, then the limit, in that order only. A step that comes next, or again, is folded
# into the SELECT it is written after; one that comes earlier than the last clause applied is a SELECT over the rows that SELECT gives, as
# every other step is. The last clause a SELECT applies is read from the SELECT.
_DISTINCT, _SORT, _DROP, _TAKE = 1, 2, 3, 4


def _stage(query: QuerySpecification) -> int:
    if not isinstance(query, OrderedQuerySpecification):
        return _DISTINCT if query.distinct else 0
    if query.limit is not None:
        return _TAKE
    if query.offset is not None:
        return _DROP
    return _SORT if query.order_by else (_DISTINCT if query.distinct else 0)


def accepts_group_by(query: QuerySpecification) -> bool:
    """Whether group by and having can still be applied: nothing that comes after them (distinct, an order, an offset, a limit) has been
    applied yet."""
    return _stage(query) == 0


def _with_clauses(query: OrderedQuerySpecification, **changes) -> OrderedQuerySpecification:
    """The query with some of its clauses changed (``order_by``, ``limit``, ``offset``, ``distinct``, ``group_by``, ``having``). A sort can read a join the query did not, so what the joins add is worked out again, and what it reads through is read through
    the steps the query has when they say the same."""
    steps = _Steps()
    for step in _joined_nodes(query):  # the steps the query reads through stand for those that say the same in what is added to it
        steps.of(step)
    result = copy.copy(query)
    for name, value in changes.items():
        setattr(result, name, [steps.rewrite(each) for each in value] if isinstance(value, list) else steps.rewrite(value))
    _derive_joins(result)
    return result


def select_over(query: QuerySpecification) -> tuple[OrderedQuerySpecification, TableAlias]:
    """A SELECT of every column of ``query``, which it reads under a name of its own."""
    alias = TableAlias(labelled(query), f"relation{next(relation_numbers)}")
    columns = [Alias(alias.column(_column_name(c), _column_type(c)), _column_name(c)) for c in query.columns]
    return build_query_specification(None, None, columns, alias, NoOperation()), alias


def _shown_column(query: QuerySpecification, column: RelationalOperationElement):
    """The column of ``query``'s select list that ``column`` is, or None if the query does not show it."""
    ref = _column_of(column)
    for shown in query.columns:
        element = shown.element if isinstance(shown, Alias) else shown
        if shown is column or element is column or (ref is not None and _column_of(element) is ref):
            return shown
    return None


def _own_sorts(query: QuerySpecification, alias: TableAlias, sorts: Sequence[SortOperation]) -> list[SortOperation]:
    """The sorts, which are of the columns ``query`` shows, as a SELECT over it reads them: the columns of ``alias``."""
    result = []
    for sort in sorts:
        found = _shown_column(query, sort.column)
        if found is None:
            names = [_column_name(c) for c in query.columns]
            raise ValueError(f"The rows after a limit or an offset are ordered by the columns of the result: {names} "
                             "(result[\"name\"].ascending())")
        name = _column_name(found)
        result.append(SortOperation(ColumnWithJoin(alias.column(name, _column_type(found)), None), sort.direction, sort.nulls_first))
    return result


def _orders_by_what_it_shows(query: OrderedQuerySpecification) -> bool:
    """Whether every sort of the query is of a column it shows, as SELECT DISTINCT ... ORDER BY needs."""
    return all(_shown_column(query, sort.column) is not None for sort in query.order_by)


def made_distinct(query: OrderedQuerySpecification) -> OrderedQuerySpecification:
    """Each distinct row of the query once. A SELECT is distinct and ordered at once, so a query that is only ordered, by columns it shows, is distinct in
    its own select."""
    if _stage(query) > _DISTINCT and not (_stage(query) == _SORT and _orders_by_what_it_shows(query)):
        query = select_over(query)[0]
    return _with_clauses(query, distinct=True)


def sorted_by(query: OrderedQuerySpecification, sorts: Sequence[SortOperation]) -> OrderedQuerySpecification:
    """The rows of the query in the order of ``sorts``, which are of the columns it shows. A column sorted again is ordered as the later sort
    asks, and the earlier sorts order the rows it leaves tied."""
    sorts = list(sorts)
    if _stage(query) > _SORT:
        inner = query
        query, alias = select_over(inner)
        sorts = _own_sorts(inner, alias, sorts)
    resorted = {_sort_target(s) for s in sorts}
    return _with_clauses(query, order_by=[*sorts, *(s for s in query.order_by if _sort_target(s) not in resorted)])


def dropped(query: OrderedQuerySpecification, count: int) -> OrderedQuerySpecification:
    """The rows of the query after the first ``count`` of them."""
    if _stage(query) >= _TAKE:
        query = select_over(query)[0]
    return _with_clauses(query, offset=count if query.offset is None else query.offset + count)


def taken(query: OrderedQuerySpecification, count: int) -> OrderedQuerySpecification:
    """The first ``count`` rows of the query."""
    return _with_clauses(query, limit=count if query.limit is None else min(query.limit, count))


def _is_condition(op: RelationalOperationElement) -> bool:
    """A computed condition: a comparison, a test, ``&``, ``~``... that is a node with operands. A boolean column is a Condition too, but a
    leaf: it is read as a column, as any other, until ``as_condition`` makes ``col = TRUE`` of it where it is used as a condition."""
    return isinstance(op, Condition) and isinstance(op, Operation)


_NAMEABLE = (ArithmeticOperation, ConcatOperation, AggregateOperation, ScalarFunctionOperation, DateExtractOperation, DateTruncOperation,
             DateArithmeticOperation, DateDiffOperation, WindowFunctionOperation)


def display_alias(col: RelationalOperationElement) -> str:
    """The name a display expression gets in a SELECT when it has not been given an explicit alias."""
    if isinstance(col, CountAllOperation):
        return 'Count'
    if isinstance(col, ConstantOperation):
        return 'Constant'
    if isinstance(col, Attribute):
        return col.display_name()
    if isinstance(col, _NAMEABLE) and col.display_name:
        return col.display_name  # a name the query gave it
    if isinstance(col, (ArithmeticOperation, ConcatOperation)) or _is_condition(col) or isinstance(col, CaseOperation):
        return 'Expression'
    return str(col)


def _reaches_to_many(op: RelationalOperationElement) -> bool:
    """Whether a value is read through a to-many association, so it repeats the row it is read for."""
    if isinstance(op, ColumnWithJoin):
        return op.parent is not None and any(step.many for step in op.parent.ancestors(include_self=True))
    if isinstance(op, (UnaryOperation, Alias)):
        return _reaches_to_many(op.element)
    if isinstance(op, BinaryOperation):
        return _reaches_to_many(op.left) or _reaches_to_many(op.right)
    return False


def _as_of_column(column: Column, node: JoinTreeNodeOperation) -> ColumnWithJoin:
    """The joined table's column, read through the join."""
    return ColumnWithJoin(Column(column.name, column.type, _table_of(column)), node)


def _as_of_root_column(column: Column) -> Column:
    """The root table's column: it is read directly, with no join."""
    return Column(column.name, column.type, _table_of(column))


def _as_of_interval_contains(start: Column, end: Column, point: Column, infinite_datetime: str | None,
                             node: JoinTreeNodeOperation):
    """``start <= point AND end > point`` (or ``end IS NULL`` when open ends are NULL)."""
    after_start = ComparisonOperation(_as_of_column(start, node), ComparisonOperator.LESS_THAN_OR_EQUAL_TO, point)
    before_end: Operation = ComparisonOperation(_as_of_column(end, node), ComparisonOperator.GREATER_THAN, point)
    if infinite_datetime is None:
        before_end = LogicalOperation(before_end, LogicalOperator.OR, IsNullOperation(_as_of_column(end, node)))
    return LogicalOperation(after_start, LogicalOperator.AND, before_end)


def _as_of_business_point(root: MilestoningColumns | None) -> Column | None:
    """The root row's point on the business-date axis: its date, or the start of its interval."""
    if isinstance(root, SingleBusinessDateColumn):
        return root.business_date_column
    if isinstance(root, BusinessDateRangeColumns):
        return root.business_date_from_column
    return None


def _as_of_processing_point(root: MilestoningColumns | None) -> Column | None:
    """The root row's point on the processing axis: its snapshot time, or the start of its interval."""
    if isinstance(root, SingleProcessingDatetimeColumn):
        return root.processing_datetime_column
    if isinstance(root, ProcessingTemporalColumns):
        return root.start_at_column
    return None


def build_as_of_join_condition(root_table: Table, node: JoinTreeNodeOperation) -> Condition | None:
    """Join condition pinning a joined milestoned table to the root row's own point in time.

    The child version chosen is the one that applied when the root row was recorded (processing axis)
    and for the root row's business date (business axis), so later changes to the child never alter
    rows already in the view. Raises ViewDefinitionError when the root has no corresponding axis.
    """
    child_table = node.join.table
    if not isinstance(child_table, MilestonedTable):
        return None
    child = child_table.milestoning_columns
    root = root_table.milestoning_columns if isinstance(root_table, MilestonedTable) else None
    where = f"'{node.join.name}' ({child_table.name}) joined from {root_table.name}"
    conditions = []

    if isinstance(child, (ProcessingTemporalColumns, SingleProcessingDatetimeColumn)):
        processing_point = _as_of_processing_point(root)
        if processing_point is None:
            raise ViewDefinitionError(
                f"{where} is processing-temporal, but {root_table.name} has no processing time to anchor it to")
        if isinstance(child, SingleProcessingDatetimeColumn):
            conditions.append(ComparisonOperation(_as_of_column(child.processing_datetime_column, node),
                                                  ComparisonOperator.EQUAL, _as_of_root_column(processing_point)))
        else:
            conditions.append(_as_of_interval_contains(child.start_at_column, child.end_at_column,
                                                       _as_of_root_column(processing_point), child.processing_infinite_datetime,
                                                       node))

    if isinstance(child, (SingleBusinessDateColumn, BusinessDateRangeColumns)):
        point = _as_of_business_point(root)
        if point is None:
            raise ViewDefinitionError(
                f"{where} has a business date, but {root_table.name} has no business date to anchor it to")
        if isinstance(child, SingleBusinessDateColumn):
            conditions.append(ComparisonOperation(_as_of_column(child.business_date_column, node),
                                                  ComparisonOperator.EQUAL, _as_of_root_column(point)))
        else:
            conditions.append(_as_of_interval_contains(child.business_date_from_column, child.business_date_to_column,
                                                       _as_of_root_column(point), child.business_infinite_datetime, node))
    return _and_all(conditions)


def check_view_joins(view: View) -> None:
    """Raise ViewDefinitionError unless every joined milestoned table can be pinned to the root row's point in time."""
    assert view.table is not None
    for node in _joined_nodes(view):
        for step in node.ancestors(include_self=True):
            if step.business_date is not None or step.processing_datetime is not None:
                raise ViewDefinitionError(
                    f"'{step.join.name}' was given a date, but a view has no dates: each joined table is pinned to the "
                    f"point in time of the row it is joined from")
        build_as_of_join_condition(view.table, node)
