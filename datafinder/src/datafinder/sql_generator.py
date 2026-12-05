import copy
import decimal
import importlib
import itertools
import re
import datetime
from functools import reduce
from typing import Any, Callable, Iterable, Iterator, Sequence, cast

import sqlglot
import sqlglot.errors

from datafinder import DateTimeAttribute, DateAttribute
from datafinder.typed_attributes import BooleanAttribute
from datafinder.attribute import Attribute
from datafinder.pgvector_dialect import PgVector
from model.milestoning import AsOf, MilestoningColumns, ProcessingTemporalColumns, SingleBusinessDateColumn, \
    SingleProcessingDatetimeColumn, \
    BusinessDateAndProcessingTemporalColumns, BiTemporalColumns, BusinessDateRangeColumns, MilestonedTable
from model.milestoning import milestoning_columns_of
from model.naming import to_snake_case
from model.view import View, ViewDefinitionError, contains_aggregate, contains_aggregate_or_window
from model.relational import LIKE_ESCAPE, Table, Relation, NamedRelation, TableAlias, QueryExpression, UnionOperation, Operation, LogicalOperator, LogicalOperation, RelationalOperationElement, \
    ComparisonOperation, ConstantOperation, ComparisonOperator, StringConstantOperation, DateConstantOperation, \
    DateTimeConstantOperation, IntegerConstantOperation, FloatConstantOperation, BooleanConstantOperation, DecimalConstantOperation, Column, NoOperation, JoinOperation, JoinTreeNodeOperation, \
    UnaryOperation, ColumnWithJoin, AggregateOperation, AggregateOperator, SortOperation, SortDirection, CountAllOperation, \
    ScalarFunction, ScalarFunctionOperation, VectorValue, DatePart, DateExtractOperation, DateTruncOperation, DateArithmeticOperation, DateDiffOperation, \
    RecentDayOfWeekOperation, CurrentDateOperation, CurrentTimestampOperation, \
    IsNullOperation, IsNotNullOperation, InOperation, NotInOperation, NotOperation, \
    WindowFunctionOperation, WindowFunction, WindowSpecification, Alias, ExistsOperation, NotExistsOperation, RelationExistsOperation, \
    OrderedQuerySpecification, QuerySpecification, BinaryOperation, ArithmeticOperation, ArithmeticOperator, ConcatOperation, CaseOperation, IntervalOperation, IntervalConstantOperation, \
    JoinKind, StringFunctionOperation
from datafinder.sql_query_builder import (
    TableAliasColumn,
    _apply_join_filters,
    _column_type,
    _compute_elidable_nodes,
    _embedded_of,
    _is_condition,
    _reaches_to_many,
    _required_joins,
    build_as_of_join_condition,
    build_milestoning_filter_operation,
    build_milestoning_filter_operation_for_date_range,
    build_query_specification,
    check_view_joins,
    collect_required_joins,
    column_types,
    display_alias,
    map_operation,
)
from datafinder.sql_strings import (
    SOURCE_DIALECT,
    _RenderedSql,
    _column_reference,
    _join_word,
    _sort_suffix,
    comparison_operator_string,
    constant_value_string,
    logical_operator_string,
    needs_parentheses,
    sql_for_dialect,
    sql_operation_to_string,
    table_alias_column_string,
)


class Join:
    """A join as the query writes it: what is joined, how, and the condition and filter in ON."""
    def __init__(self, kind: JoinKind, target: TableAlias, condition: str, filter_sql: str | None = None):
        self.kind = kind
        self.target = target
        self.condition = condition
        self.filter_sql = filter_sql


# --- the steps written after a query, folded into SELECTs ---------------------------------------------------------------------


# Comparisons that are never true for a missing value. These are guarded on an optional property with IS NOT NULL;
# it does not guard = (which a missing value never matches either). A <> against a value is not guarded but widened: <> or IS NULL.
_GUARDED_COMPARISONS = (
    ComparisonOperator.LESS_THAN, ComparisonOperator.GREATER_THAN, ComparisonOperator.LESS_THAN_OR_EQUAL_TO,
    ComparisonOperator.GREATER_THAN_OR_EQUAL_TO, ComparisonOperator.LIKE,
)


_NEGATED_EQUALITY = {ComparisonOperator.EQUAL: ComparisonOperator.NOT_EQUAL, ComparisonOperator.NOT_EQUAL: ComparisonOperator.EQUAL}


class _ProjectionJoin:
    """The key of the join that a node has for what the query reads outside its WHERE, where the node is joined twice."""

    def __init__(self, node: JoinTreeNodeOperation):
        self.node = node


class _CorrelatedStep:
    """The key of the table that a to-many step has inside the subquery of an aggregate of it, apart from any join the query has of that step."""

    def __init__(self, node: JoinTreeNodeOperation):
        self.node = node


def _is_milestoned_step(node: JoinTreeNodeOperation) -> bool:
    return milestoning_columns_of(node.join.table) is not None


def _split_milestoned_joins(query: QuerySpecification, asked: Operation, elidable: set) -> list[JoinTreeNodeOperation]:
    """The steps that are joined once for the WHERE and once for the rest of the query, as Legend joins them.

    A to-one milestoned step reached through another milestoned step, whose columns the WHERE reads and the select (or a group by, an order
    or a having) reads too, is two independent joins: the filter holds for one row of the table and the column is read from another. Where the
    table has several rows for the key, as the sets of a union do, the rows of the query are each of the one multiplied by each of the other.
    The step it is reached through, and any step that is to-many, not milestoned, or reached through none, stays one join that both read: for
    a to-many step the filter and the values read are of the same row, as a query over its rows means.
    """
    in_where: dict = {}
    collect_required_joins(asked, {}, in_where)
    if not in_where:
        return []
    read: dict = {}
    reached: dict = {}
    reads = [*query.columns, *query.group_by, *(sort.column for sort in getattr(query, "order_by", [])), query.having]
    for expression in reads:
        collect_required_joins(expression, reached, read)
    split: dict = {}
    for node_id in in_where:
        node = reached.get(node_id)
        if node is None or node_id in elidable or node_id not in read or node.many or not _is_milestoned_step(node):
            continue
        if any(_is_milestoned_step(above) for above in node.ancestors()):
            split[node_id] = node
    # a step that is read through a step that is joined twice is joined with that one
    grew = True
    while grew:
        grew = False
        for node_id, node in reached.items():
            if node_id not in split and node.parent is not None and id(node.parent) in split and node_id not in elidable:
                split[node_id] = node
                grew = True
    return list(split.values())


class SQLQueryGenerator:
    _select: list[Alias]
    _from: set[TableAlias]
    _join: list[Join]
    __table_alias_incr: int
    _where: str

    def __init__(self, first_alias: int = 0):
        self._having = ''
        self._select = []
        self._from = set()
        self._join = []
        self._group_by_parts = []
        self._order_by_parts = []
        self.__table_alias_incr = first_alias
        self.__table_aliases_by_table = {}
        self.__added_join_ids = set()
        self.__split_ids: set = set()  # nodes joined once for the WHERE and once for everything else
        self.__projection_keys: dict = {}
        self.__reading_where = False
        self.__correlated: dict = {}  # id of a step -> its key, while an aggregate of it is written as a subquery
        self.__elidable_ids: set = set()
        self._sub_selects: dict = {}
        self._root_table = None
        self._query_joins: list[JoinOperation] = []
        self._join_filters: dict = {}

    def __compute_elidable_ids(self, query: QuerySpecification) -> set:
        """Determine upfront which join nodes can be satisfied entirely by embedded (join-less)
        alternates, so every later leaf resolution can build the right TableAliasColumn directly —
        see __resolve."""
        node_refs: dict = {}
        _required_joins(query, node_refs)
        return _compute_elidable_nodes(node_refs)

    def __resolve(self, op: 'Attribute | ColumnWithJoin') -> tuple[Column, JoinTreeNodeOperation | None]:
        """Return the (column, parent) an Attribute/ColumnWithJoin should actually reference,
        substituting its embedded alternate when the join it depends on has been elided."""
        if isinstance(op, Attribute):
            column, parent = op.column(), op.parent()
        else:
            column, parent = op.column, op.parent
        if parent is not None and id(parent) in self.__elidable_ids:
            embedded = _embedded_of(op)
            if embedded is not None:
                return self.__resolve(embedded)
        return column, parent

    def __guarded(self, op: RelationalOperationElement, guard: bool = True) -> RelationalOperationElement:
        """The condition with an explicit ``IS NOT NULL`` before each ordering or pattern comparison on a value that can
        be missing, for what a query asks of a class. The guard changes no row. A ``<>`` of a column and a value also
        matches a missing value, for any column or expression: ``<> x OR IS NULL``, and one of two columns that is missing matches
        the other that is not. An ``=`` of two columns that can be missing also matches when both are. It is not added
        to a join's own filter (its milestoning dates and kwargs), which is not that, so it is never passed through here. HAVING gets
        the ``<>`` alternative only (``guard=False``): its own ordering comparisons are left as written."""
        if isinstance(op, LogicalOperation):
            return LogicalOperation(self.__guarded(op.left, guard), op.operator, self.__guarded(op.right, guard))
        if isinstance(op, NotOperation):
            negated = self.__negated(op.element)
            if negated is not None:
                return self.__guarded(negated, guard)
            return op
        if guard and isinstance(op, ComparisonOperation) and op.operator in _GUARDED_COMPARISONS \
                and isinstance(op.left, ColumnWithJoin) and self.__resolve_optional(op.left):
            return LogicalOperation(IsNotNullOperation(op.left), LogicalOperator.AND, op)
        if isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.NOT_EQUAL \
                and not isinstance(op.left, ConstantOperation) and isinstance(op.right, ConstantOperation):
            # a missing value is different from any value: <> x OR is null, for a column and for a function or other
            # expression of one, whose value is missing when a column it reads is
            return LogicalOperation(op, LogicalOperator.OR, IsNullOperation(op.left))
        if isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.NOT_EQUAL \
                and not isinstance(op.left, ConstantOperation) and not isinstance(op.right, ConstantOperation):
            # two values are different when one is missing and the other is not, as well as when they differ
            one_missing = LogicalOperation(
                LogicalOperation(IsNullOperation(op.left), LogicalOperator.AND, IsNotNullOperation(op.right)),
                LogicalOperator.OR,
                LogicalOperation(IsNotNullOperation(op.left), LogicalOperator.AND, IsNullOperation(op.right)))
            return LogicalOperation(op, LogicalOperator.OR, one_missing)
        if isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.EQUAL \
                and not isinstance(op.left, ConstantOperation) and not isinstance(op.right, ConstantOperation) \
                and self.__may_be_missing(op.left) and self.__may_be_missing(op.right):
            # two missing values are the same: a = b OR both are missing, as IS NOT DISTINCT FROM is
            both_missing = LogicalOperation(IsNullOperation(op.left), LogicalOperator.AND, IsNullOperation(op.right))
            return LogicalOperation(op, LogicalOperator.OR, both_missing)
        return op

    def __negated(self, op: RelationalOperationElement) -> RelationalOperationElement | None:
        """``NOT op`` as a condition with no NOT, when it can be, or ``None``. ``NOT (a = b)`` is ``a <> b``, so that a missing value is
        different, as the ``<>`` says; ``NOT (a <> b)`` is ``a = b``, and a NOT over AND or OR is pushed in to what they join. A NOT over an
        ordering or a pattern is left as it is: a missing value is not less than anything, and not greater either."""
        if isinstance(op, ComparisonOperation) and op.operator in _NEGATED_EQUALITY:
            return ComparisonOperation(op.left, _NEGATED_EQUALITY[op.operator], op.right)
        if isinstance(op, NotOperation):
            return op.element
        if isinstance(op, LogicalOperation):
            left, right = self.__negated(op.left), self.__negated(op.right)
            if left is None and right is None:
                return None
            left = NotOperation(op.left) if left is None else left
            right = NotOperation(op.right) if right is None else right
            flipped = LogicalOperator.OR if op.operator == LogicalOperator.AND else LogicalOperator.AND
            return LogicalOperation(left, flipped, right)
        return None

    def __may_be_missing(self, op: RelationalOperationElement) -> bool:
        """Whether ``op`` can be missing: a column that is nullable, or read through a join that can leave it out, can; a count cannot; anything else is taken to."""
        if isinstance(op, CountAllOperation) or (isinstance(op, AggregateOperation)
                                                  and op.operator in (AggregateOperator.COUNT, AggregateOperator.COUNT_DISTINCT)):
            return False
        return self.__resolve(op)[0].nullable or self.__resolve_optional(op) if isinstance(op, ColumnWithJoin) else True

    def __resolve_optional(self, op: ColumnWithJoin) -> bool:
        """Whether the value ``op`` reads can be missing, in the join or embedded form that is used for it."""
        if op.parent is not None and id(op.parent) in self.__elidable_ids and op.embedded is not None:
            return self.__resolve_optional(op.embedded)
        return op.optional

    def generate(self, query: QuerySpecification):
        self._root_table = query.table
        self._query_joins = query.joins
        self._join_filters = query.join_filters
        self.__elidable_ids = self.__compute_elidable_ids(query)
        self._sub_selects = query.sub_selects
        ordered = isinstance(query, OrderedQuerySpecification)
        order_by = query.order_by if ordered else []
        asked = query.filter
        if query.as_of is not None and query.as_of.filter is not None:
            asked = query.as_of.filter if isinstance(asked, NoOperation) else LogicalOperation(asked, LogicalOperator.AND, query.as_of.filter)
        split = _split_milestoned_joins(query, asked, self.__elidable_ids)
        self.__split_ids = {id(node) for node in split}
        self.__reading_where = True  # the joins of the WHERE come first, as the query's filter is read before its columns
        try:
            for node in split:
                self.__add_join(node)
        finally:
            self.__reading_where = False
        self.select(query.columns)
        self.__reading_where = True
        try:
            self._where = self.build_filter(self.__guarded(asked))
        finally:
            self.__reading_where = False
        required_joins: dict = {}
        for group_by_expr in query.group_by:
            self.__collect_required_joins(group_by_expr, required_joins)
        for sort_op in order_by:
            self.__collect_required_joins(sort_op.column, required_joins)
        for parent in required_joins.values():
            self.__add_join(parent)
        self._group_by_parts = self.__group_by_parts(query)
        self._having = ''
        having = query.having
        if having is not None:
            having_joins: dict = {}
            self.__collect_required_joins(having, having_joins)
            for parent in having_joins.values():
                self.__add_join(parent)
            self._having = self.build_filter(self.__guarded(having, guard=False))
        constants = {id(c.element): c.name for c in query.columns if isinstance(c, Alias) and isinstance(c.element, ConstantOperation)}
        self._order_by_parts = [
            # a constant is sorted by the name it is selected under: a literal in ORDER BY is not a column (a number is a position)
            ('"' + constants[id(s.column)].replace('"', '""') + '"' if id(s.column) in constants else self.__sort_expression(s.column))
            + _sort_suffix(s)
            for s in order_by
        ]
        self._limit = query.limit if ordered else None
        self._distinct = query.distinct
        self._offset = query.offset if ordered else None

    def __group_by_parts(self, query: QuerySpecification) -> list[str]:
        """The GROUP BY of a query: the grouping it was given, else the grouping its columns imply.

        Columns that are not aggregated are what the aggregates are computed for, so a query that selects both is
        grouped by those columns (as ``df.groupby(columns).agg(...)`` does). An aggregate read through a to-many
        association is computed for each row of the root table, so the root's primary key is grouped
        by too. A query that selects only aggregates over the root's own columns is not grouped: the aggregate covers
        every row."""
        if query.group_by or not isinstance(query, OrderedQuerySpecification):
            return [self.__attr_to_col_string(a) if isinstance(a, (Attribute, ColumnWithJoin, Column))
                    else sql_operation_to_string(self.__rewrite_operation(a)) for a in query.group_by]
        aggregates = [c for c in query.columns if contains_aggregate(c)]
        if not aggregates:
            return []
        per_root = query.table is not None and any(_reaches_to_many(c) for c in aggregates)
        keys = [self.__attr_to_col_string(c) for c in query.table.primary_key] \
            if per_root and isinstance(query.table, Table) else []
        grouped = [sql_operation_to_string(shown.element) for column, shown in zip(query.columns, self._select)
                   if not contains_aggregate_or_window(column)]
        return list(dict.fromkeys([*keys, *grouped]))

    def __sort_expression(self, expression: RelationalOperationElement) -> str:
        """What a sort orders by: a column, an expression such as an aggregate, or a column of the select by the name it is given there."""
        if isinstance(expression, Alias):
            return '"' + expression.name.replace('"', '""') + '"'
        if isinstance(expression, (ColumnWithJoin, Attribute)):
            return self.build_filter(expression)
        return sql_operation_to_string(self.__rewrite_operation(expression))

    def __in_operand(self, element: RelationalOperationElement) -> str:
        """What IN is of: a condition is bracketed, as a comparison and an AND are looser than IN."""
        sql = self.build_filter(element)
        return '(' + sql + ')' if _is_condition(element) and not isinstance(element, (InOperation, NotInOperation)) else sql

    def __attr_to_col_string(self, attr: 'Attribute | ColumnWithJoin | Column') -> str:
        if isinstance(attr, Column):
            return _column_reference(self.__table_alias_for_table(attr.owner_relation).name, attr.name)
        column, parent = self.__resolve(attr)
        ta = self.__table_alias_for_table(column.owner_relation, key=self.__join_target_key(parent) if parent is not None else None)
        return _column_reference(ta.name, column.name)

    def __join_target_key(self, parent: JoinTreeNodeOperation | None):
        """Cache key for the join target alias. Always keyed by node identity so the
        alias in SELECT matches the alias registered in __add_join. A node that is joined twice is keyed by its own
        identity where the WHERE reads it, and by another where anything else does."""
        if parent is not None and id(parent) in self.__correlated:
            return self.__correlated[id(parent)]
        if parent is not None and id(parent) in self.__split_ids and not self.__reading_where:
            return self.__projection_keys.setdefault(id(parent), _ProjectionJoin(parent))
        return parent

    def __table_alias_for_column(self, column: Column, parent: JoinTreeNodeOperation | None = None) -> TableAlias:
        key = self.__join_target_key(parent) if parent is not None else None
        return self.__table_alias_for_table(column.owner_relation, key=key)

    def __case_sql(self, case: CaseOperation) -> str:
        """The CASE written out now: its condition can only be rendered while the query is being built."""
        def branch(value: RelationalOperationElement) -> str:
            return constant_value_string(value) if isinstance(value, ConstantOperation) \
                else sql_operation_to_string(self.__rewrite_operation(value))
        sql = 'CASE WHEN ' + self.build_filter(self.__guarded(case.condition)) + ' THEN ' + branch(case.then)
        if case.default is not None:
            sql += ' ELSE ' + branch(case.default)
        return sql + ' END'

    def __rewrite_operation(self, op: RelationalOperationElement):
        return map_operation(op, self.__rewritten)

    def __rewritten(self, op: Any):
        """What takes the place of a column, a CASE or a condition in a SELECT or a WHERE; None for any other expression, which is rewritten by what it is made of."""
        if isinstance(op, (Attribute, ColumnWithJoin)):
            column, parent = self.__resolve(op)
            return TableAliasColumn(column, self.__table_alias_for_column(column, parent))
        elif isinstance(op, Column):
            return TableAliasColumn(op, self.__table_alias_for_table(op.owner_relation))
        elif isinstance(op, CaseOperation):
            return _RenderedSql(self.__case_sql(op))
        elif _is_condition(op):  # a condition inside an expression, such as the argument of an aggregate
            return _RenderedSql(self.build_filter(op))
        return None

    def __collect_required_joins(self, op: RelationalOperationElement | None, required_joins: dict):
        collect_required_joins(op, required_joins, resolve=self.__resolve)

    def select(self, cols: Sequence[RelationalOperationElement]):
        required_joins: dict = {}
        if self._root_table is not None:
            self._from.add(self.__table_alias_for_table(self._root_table))
        for join in self._query_joins:  # the query's own joins, always written: the relations are named in the order they are joined
            target = self.__table_alias_for_table(join.target)
            self._join.append(Join(join.kind, target, self.build_filter(join.operation)))

        for col in cols:
            self.__collect_required_joins(col, required_joins)
            rewritten = self.__rewrite_operation(col)
            if _is_condition(col):
                rewritten = _RenderedSql(self.build_filter(self.__guarded(col)))

            if isinstance(col, Alias):
                inner = _RenderedSql(self.build_filter(self.__guarded(col.element))) if _is_condition(col.element) \
                    else self.__rewrite_operation(col.element)
                self._select.append(Alias(inner, col.name))
            else:
                self._select.append(Alias(rewritten, display_alias(col)))

        for node in required_joins.values():
            self.__add_join(node)

    def __add_join(self, node: JoinTreeNodeOperation):
        key = self.__join_target_key(node)
        if id(key) in self.__added_join_ids:
            return
        # Add ancestor joins first so intermediate tables are available
        if node.parent is not None:
            self.__add_join(node.parent)
        self.__added_join_ids.add(id(key))
        join = node.join
        if node.parent is None:
            source = next((c for c in join.columns() if not join.is_target(c)), None)
            assert source is not None, f"Join '{join.name}' reads nothing of what it is joined from"
            self._from.add(self.__table_alias_for_table(source.owner_relation))
        target_alias = self.__table_alias_for_table(join.target, key=key)
        condition, on_filter = self.__step_conditions(node, target_alias)
        self._join.append(Join(join.kind, target_alias, condition, on_filter))

    def __step_conditions(self, node: JoinTreeNodeOperation, target_alias: TableAlias) -> tuple[str, str | None]:
        """What says which rows of the step's table are the step: the join's own condition, and the step's filter and dates (``None`` when it has
        none, or the table is a sub-select, which carries the filter itself)."""
        condition = self.build_filter(self.__sided(node.join.operation, node))
        on_filter = None if isinstance(target_alias.relation, OrderedQuerySpecification) else self._join_filters.get(id(node))
        return condition, self.build_filter(on_filter) if on_filter else None

    def __sided(self, op: RelationalOperationElement, node: JoinTreeNodeOperation) -> RelationalOperationElement:
        """A join's condition with each column under the alias of its side: the joined table's under the step's, any
        other under the one it is joined from. An equality of two columns has the key first, as a join is
        defined as key = foreign key."""
        def alias_of(column: Column) -> TableAliasColumn:
            key = self.__join_target_key(node if node.join.is_target(column) else node.parent)
            return TableAliasColumn(column, self.__table_alias_for_table(column.owner_relation, key=key))

        def side(op: RelationalOperationElement) -> RelationalOperationElement:
            if isinstance(op, Column):
                return alias_of(op)
            if isinstance(op, ComparisonOperation):
                return ComparisonOperation(side(op.left), op.operator, side(op.right))
            if isinstance(op, LogicalOperation):
                return LogicalOperation(side(op.left), op.operator, side(op.right))
            if isinstance(op, (NotOperation, IsNullOperation, IsNotNullOperation)):
                return type(op)(side(op.element))
            return op

        if isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.EQUAL \
                and isinstance(op.left, Column) and isinstance(op.right, Column) \
                and op.right.primary_key and not op.left.primary_key:
            op = ComparisonOperation(op.right, op.operator, op.left)
        return side(op)

    def build_filter(self, op:RelationalOperationElement) -> str:
        if isinstance(op, NoOperation):
            return ''
        elif isinstance(op, ExistsOperation):
            col = op.node.join.keys()[1]
            return self.build_filter(ColumnWithJoin(col, op.node)) + ' IS NOT NULL'
        elif isinstance(op, RelationExistsOperation):
            inner = self.__table_alias_for_table(op.relation)
            return 'EXISTS (SELECT 1 FROM ' + self.__relation_sql(inner) + ' AS ' + inner.name + ' WHERE ' \
                + self.build_filter(op.condition) + ')'
        elif isinstance(op, NotExistsOperation):
            col = op.node.join.keys()[1]
            return self.build_filter(ColumnWithJoin(col, op.node)) + ' IS NULL'
        elif isinstance(op, InOperation):
            return self.__in_operand(op.element) + ' IN (' + ', '.join(constant_value_string(v) for v in op.values) + ')'
        elif isinstance(op, NotInOperation):
            column = self.__in_operand(op.element)
            sql = column + ' NOT IN (' + ', '.join(constant_value_string(v) for v in op.values) + ')'
            # NULL NOT IN (...) is not true in SQL, so a nullable column has to match its NULLs explicitly
            if isinstance(op.element, ColumnWithJoin) and self.__resolve(op.element)[0].nullable:
                return '(' + sql + ' OR ' + column + ' IS NULL)'
            return sql
        elif isinstance(op, NotOperation):
            return 'NOT (' + self.build_filter(op.element) + ')'
        elif isinstance(op, IsNotNullOperation):
            return self.build_filter(op.element) + ' IS NOT NULL'
        elif isinstance(op, IsNullOperation):
            return self.build_filter(op.element) + ' IS NULL'
        elif isinstance(op, LogicalOperation):
            left_str = self.build_filter(op.left)
            right_str = self.build_filter(op.right)
            if needs_parentheses(op, op.left):
                left_str = '(' + left_str + ')'
            if needs_parentheses(op, op.right):
                right_str = '(' + right_str + ')'
            return left_str + logical_operator_string(op.operator) + right_str
        elif isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.MATCHES:
            return self.build_filter(op.left) + ' ~ ' + self.build_filter(op.right)
        elif isinstance(op, ComparisonOperation):
            sql = self.build_filter(op.left) + comparison_operator_string(op.operator) + self.build_filter(op.right)
            if op.operator in (ComparisonOperator.LIKE, ComparisonOperator.NOT_LIKE) \
                    and isinstance(op.right, StringConstantOperation) and LIKE_ESCAPE in op.right.value:
                sql += " ESCAPE '" + LIKE_ESCAPE + "'"  # the pattern has a literal %, _ or escape character in it
            return sql
        elif isinstance(op, BooleanAttribute):
            return self.build_filter(op.is_true())  # a boolean column alone is the condition: it is the same as .eq(True)
        elif isinstance(op, ConstantOperation):
            return constant_value_string(op)
        elif isinstance(op, TableAliasColumn):
            return table_alias_column_string(op)
        elif isinstance(op, ColumnWithJoin):
            column, node = self.__resolve(op)
            if node is not None:
                ta = self.__table_alias_for_table(column.owner_relation, key=self.__join_target_key(node))
                self.__add_join(node)
            else:
                ta = self.__table_alias_for_table(column.owner_relation)
            return _column_reference(ta.name, column.name)
        elif isinstance(op, Column):
            ta = self.__table_alias_for_table(op.owner_relation)
            return _column_reference(ta.name, op.name)
        elif isinstance(op, (ArithmeticOperation, ConcatOperation, ScalarFunctionOperation, DateTruncOperation,
                             DateExtractOperation, DateArithmeticOperation, DateDiffOperation,
                             AggregateOperation, CountAllOperation, CaseOperation)):
            # an expression compared in a filter, or a conditional that is the filter: it needs its columns' joins, then it is written as in a select list
            if self.__reading_where:
                op = self.__correlate_aggregates(op)  # an aggregate of a to-many step is a subquery: a WHERE cannot hold one, and a join would repeat the row
            required_joins: dict = {}
            self.__collect_required_joins(op, required_joins)
            for parent in required_joins.values():
                self.__add_join(parent)
            return sql_operation_to_string(self.__rewrite_operation(op))
        else:
            raise ValueError(op)

    def __correlate_aggregates(self, op: RelationalOperationElement) -> RelationalOperationElement:
        """The expression with each aggregate of a to-many step written as the scalar subquery that is its value for the row: it is no
        join of the step, so the row is not repeated, and no WHERE holds an aggregate. Only arithmetic and functions are looked into."""
        return map_operation(op, self.__as_subquery)

    def __as_subquery(self, op: Any):
        if isinstance(op, AggregateOperation) and op.window is None:
            steps: dict = {}
            self.__collect_required_joins(op, steps)
            if any(step.many for step in steps.values()):
                return _RenderedSql(self.__correlated_subquery(op, list(steps.values())))
        elif isinstance(op, (ArithmeticOperation, ScalarFunctionOperation)):
            return None
        return op

    def __correlated_subquery(self, aggregate: AggregateOperation, reached: list) -> str:
        """``(SELECT <aggregate> FROM <the to-many step> WHERE <its join to the row> AND <its filter and dates>)``: the steps the aggregate
        reads below the first are joined in the subquery, each as it is joined in the query."""
        steps: dict = {}
        for node in reached:
            for step in node.ancestors(include_self=True):
                steps[id(step)] = step
        tops = [node for node in steps.values() if node.parent is None]
        if len(tops) != 1 or not tops[0].many:
            raise ValueError("An aggregate in a filter has to read through a to-many step from the row being filtered: "
                             "the first step it follows is to-one, which a subquery of it cannot be correlated to")
        top = tops[0]
        ordered = sorted(steps.values(), key=lambda node: sum(1 for _ in node.ancestors()))
        outer = self.__correlated
        self.__correlated = {**outer, **{id(node): _CorrelatedStep(node) for node in ordered}}
        try:
            value = sql_operation_to_string(self.__rewrite_operation(aggregate))
            first = self.__table_alias_for_table(top.join.target, key=self.__correlated[id(top)])
            conditions = [part for part in self.__step_conditions(top, first) if part]
            joins = []
            for node in ordered[1:]:
                target = self.__table_alias_for_table(node.join.target, key=self.__correlated[id(node)])
                joins.append(Join(node.join.kind, target, *self.__step_conditions(node, target)))
        finally:
            self.__correlated = outer
        return f'(SELECT {value} FROM {self.__relation_sql(first)} AS {first.name}{"".join(map(self.__join_sql, joins))} WHERE {" AND ".join(conditions)})'

    def __table_alias_for_table(self, table: Relation, key=None) -> TableAlias:
        if not isinstance(table, NamedRelation):
            raise TypeError(f"A relation read by name needs a name: {table!r}")
        cache_key = key if key is not None else table.qualified_name
        if cache_key in self.__table_aliases_by_table:
            return self.__table_aliases_by_table[cache_key]
        if key is not None and id(key) in self._sub_selects:
            ta = self.__new_alias(self._sub_selects[id(key)])
        elif isinstance(table, TableAlias):
            ta = self.__new_alias(table.relation)  # a relation read under a name: the relation itself is what is written
        else:
            ta = self.__new_alias(table)
        self.__table_aliases_by_table[cache_key] = ta
        return ta

    def __new_alias(self, relation: Relation) -> TableAlias:
        ta = TableAlias(relation, "t" + str(self.__table_alias_incr))
        self.__table_alias_incr += 1
        return ta

    def __relation_sql(self, alias: TableAlias) -> str:
        """What follows FROM or JOIN: the table's name, or the query in parentheses, written by a generator of its own
        that numbers its aliases after this one's."""
        relation = alias.relation
        if isinstance(relation, Table):
            return relation.qualified_name
        assert isinstance(relation, QueryExpression), f"Not a relation to read from: {relation!r}"
        return '(' + self.__query_sql(relation) + ')'

    def __query_sql(self, relation: 'QueryExpression') -> str:
        """A query written by a generator of its own that numbers its aliases after this one's; a union is its two queries."""
        if isinstance(relation, UnionOperation):
            return self.__union_side_sql(relation.left) + (' UNION ALL ' if relation.all else ' UNION ') \
                + self.__union_side_sql(relation.right)
        assert isinstance(relation, QuerySpecification)
        nested = SQLQueryGenerator(first_alias=self.__table_alias_incr)
        nested.generate(relation)
        sql = nested.build_query_string()  # it names its own relations as it is written, so read its count after
        self.__table_alias_incr = nested.__table_alias_incr
        return sql

    def __union_side_sql(self, side: 'QueryExpression') -> str:
        """One side of a union: in brackets if it has an ORDER BY, a row limit or an offset, as SQL needs for them to belong
        to that side and not to the whole union."""
        sql = self.__query_sql(side)
        if isinstance(side, OrderedQuerySpecification) and (side.order_by or side.limit is not None or side.offset):
            return '(' + sql + ')'
        return sql

    def __join_sql(self, j: Join) -> str:
        return _join_word(j.kind) + self.__relation_sql(j.target) + ' AS ' + j.target.name + ' ON (' + j.condition \
            + (' AND ' + j.filter_sql if j.filter_sql else '') + ')'

    def build_query_string(self) -> str:
        joins = map(self.__join_sql, self._join)
        from_sql = ','.join(map(lambda ta: self.__relation_sql(ta) + ' AS ' + ta.name, self._from))
        return ('SELECT DISTINCT ' if self._distinct else 'SELECT ') + ','.join(map(lambda ca: sql_operation_to_string(ca), self._select)) \
            + ' FROM ' + from_sql \
            + ''.join(joins) \
            + self.__build_where() \
            + self.__build_group_by() \
            + self.__build_having() \
            + self.__build_order_by() \
            + self.__build_limit() \
            + self.__build_offset()

    def __build_where(self) -> str:
        where = ''.join(self._where)
        return ' WHERE ' + where if where else ''

    def __build_group_by(self) -> str:
        if not self._group_by_parts:
            return ''
        return ' GROUP BY ' + ', '.join(self._group_by_parts)

    def __build_having(self) -> str:
        return ' HAVING ' + self._having if self._having else ''

    def __build_order_by(self) -> str:
        if not self._order_by_parts:
            return ''
        return ' ORDER BY ' + ', '.join(self._order_by_parts)

    def __build_offset(self) -> str:
        return '' if self._offset is None else ' OFFSET ' + str(self._offset)

    def __build_limit(self) -> str:
        if self._limit is None:
            return ''
        return ' LIMIT ' + str(self._limit)


def to_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
           columns: Sequence, table, op,
           order_by: list | None = None, group_by: list | None = None,
           limit: int | None = None, validate_sqlglot: bool = True,
           business_date_to: datetime.date | None = None, distinct: bool = False,
           offset: int | None = None, having=None,
           processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    query = build_query_specification(business_date, processing_datetime, columns, table, op,
                                  order_by or [], group_by or [], limit,
                                  business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                                  processing_datetime_to=processing_datetime_to)
    return query_sql_to_string(query, validate_sqlglot=validate_sqlglot)


def query_sql_to_string(query: QuerySpecification, validate_sqlglot: bool = True) -> str:
    qe = SQLQueryGenerator()
    qe.generate(query)
    sql = qe.build_query_string()
    if validate_sqlglot:
        sqlglot.transpile(sql, read=SOURCE_DIALECT, error_level=sqlglot.ErrorLevel.RAISE)
    return sql


# --- views -------------------------------------------------------------------------------------------------------


def view_select_to_string(view: View) -> str:
    """The ``SELECT`` a view is defined by, in generic SQL.

    The view's join filters are set here, immediately before rendering, and not when the view is built.
    """
    check_view_joins(view)
    table = view.table
    assert table is not None
    _apply_join_filters(view, lambda node: build_as_of_join_condition(table, node))
    return query_sql_to_string(view, validate_sqlglot=False)


def view_sql_to_string(view: View, dialect: str | None = None) -> str:
    """``CREATE OR REPLACE VIEW`` DDL for the view, in the SQL the generator writes (Postgres) or transpiled to ``dialect`` (e.g. 'databricks')."""
    sql = f"CREATE OR REPLACE VIEW {view.qualified_name} AS " + view_select_to_string(view)
    if dialect is None:
        sqlglot.transpile(sql, read=SOURCE_DIALECT, error_level=sqlglot.ErrorLevel.RAISE)
        return sql
    return sql_for_dialect(sql, dialect)
