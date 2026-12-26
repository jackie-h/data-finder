import datetime
import decimal
from enum import Enum
from functools import reduce
from typing import Callable, TypeVar

from model.iso_dates import parse_date, parse_datetime
from model.milestoning import MilestoningColumns
from model.query_sets import union_alias
from model.sql_query import parse_query_reads

from model.relational import (
    Column, ColumnWithJoin, ExistsOperation, NotExistsOperation, JoinTreeNodeOperation, JoinOperation, JoinKind, LogicalOperation,
    LogicalOperator, Operation, RelationalOperationElement, TableAlias,
)


class _Side:
    """One side of a join of a table to itself, to say which of its columns a condition reads."""

    def __init__(self, relation):
        self.relation = relation

    def column(self, name: str, type: str) -> Column:
        if isinstance(self.relation, TableAlias):
            return self.relation.column(name, type)
        return Column(name, type, self.relation)


def derived_table(name: str, sql: str, reads: list, columns: list, where: str,
                  milestoning: 'Callable[[Callable[[str], Column]], MilestoningColumns] | None' = None) -> TableAlias:
    """The query of ``sql``, which reads the relations ``reads``, as a table under ``name`` that has ``columns``: what a class is mapped
    to when the mapping gives it a query. It is read into the query model each time a finder module is imported, and a query over it
    writes it as a derived table (``FROM (SELECT ...) AS t0``); nothing is created in the database or kept between queries."""
    query, used = parse_query_reads(sql, reads, where)
    alias = TableAlias(query, name, columns)
    alias.sql, alias.reads = sql, used
    if milestoning is not None:  # the columns that milestone it are columns the query gives, which the alias owns
        own = [c for c in alias.columns if isinstance(c, Column)]
        alias.milestoning_columns = milestoning(lambda column_name: next(c for c in own if c.name == column_name))
    return alias


def derived_union(name: str, sets: list[tuple[TableAlias, str]], where: str,
                  milestoning: 'Callable[[Callable[[str], Column]], MilestoningColumns] | None' = None) -> TableAlias:
    """The queries of the sets of a class, each with the name of its set, put together as one query under ``name``: what a class is mapped to when it
    is mapped to several queries. Each row says which set it came from in its column ``_set``."""
    alias = union_alias(name, sets, where)
    if milestoning is not None:
        own = [c for c in alias.columns if isinstance(c, Column)]
        alias.milestoning_columns = milestoning(lambda column_name: next(c for c in own if c.name == column_name))
    return alias


def keys_join(name: str, table, source, target, kind: JoinKind, condition: Operation | Callable | None = None,
              reverse: bool = False) -> JoinOperation:
    """``table`` joined where its ``target`` column equals the ``source`` column of what is joined from, and where
    ``condition`` holds besides, such as ``firmTable.ID = personTable.FIRMID and firmTable.FLAG is null``. The
    condition reads the columns of the two tables, which say which side they are on.

    A join of a table to itself has the same table on both sides, so its condition is a function of the two sides,
    ``lambda plain, target: ...``, such as ``personTable.MANAGERID = {target}.ID``: ``plain`` makes the columns of the
    table the join starts from, and ``target`` those of the one it reaches. ``reverse`` is that the join is followed from
    the other end, so the sides trade places."""
    join = JoinOperation.on_keys(name, table, source, target, kind)
    if condition is None:
        return join
    if callable(condition):
        if not isinstance(join.target, TableAlias):
            raise ValueError(f"Join '{name}' joins {table.name} to another table: its condition is not one of a self join")
        parent, joined = _Side(source.owner_relation), _Side(join.target)
        resolved = condition(joined, parent) if reverse else condition(parent, joined)
    elif join.target is not table:
        raise ValueError(f"Join '{name}' joins {table.name} to itself: its condition needs to say which side each column is on")
    else:
        resolved = condition
    return JoinOperation(name, join.target, LogicalOperation(join.operation, LogicalOperator.AND, resolved), kind)


def via_joins(parent: JoinTreeNodeOperation | None, hops: list, business_date=None,
              processing_datetime=None) -> JoinTreeNodeOperation | None:
    """The step a property mapped through other tables hangs from: ``parent`` followed by a step through each hop, a
    (from column, table, to column) triple, in order. The tables carry no class, so the steps have no name. The dates
    the property was given are those of each step through a table on the way, as they are of the step that follows."""
    node = parent
    for hop in hops:
        source, table, target = hop[:3]
        condition = hop[3] if len(hop) > 3 else None
        node = JoinTreeNodeOperation(keys_join('', table, source, target, JoinKind.LEFT, condition), node, optional=True,
                                     business_date=business_date, processing_datetime=processing_datetime)
    return node


def display_prefix(relation_name: str, parent_join: JoinTreeNodeOperation | None) -> str:
    """The display-name prefix for a column reached through a join: the relation names from the root, so
    ``account().branch().city()`` is "Account Branch City" and not just "Branch City"."""
    names = [relation_name]
    node = parent_join
    while node is not None:
        names.append(node.join.name)
        node = node.parent
    return ' '.join(name.title() for name in reversed(names) if name)


def _structure(value, own, depth: int = 0):
    """What a condition says, apart from the objects that say it, so two conditions that say the same compare equal: the
    same operations over the same columns of the same tables and the same values. A column of ``own``, the navigation the
    condition is on, is "own" whichever copy of the navigation it was written on; a column of any other step is that step,
    so a condition that reads another step is the same only as one that reads that very step."""
    if isinstance(value, ColumnWithJoin):
        relation = value.column.owner_relation
        return ('column', value.column.name, type(relation).__name__, getattr(relation, 'name', None),
                'own' if value.parent is own else id(value.parent), _structure(value.embedded, own, depth + 1))
    if isinstance(value, Enum):
        return (type(value).__name__, value.name)
    if value is None or isinstance(value, (str, int, float, bool, bytes, datetime.date, datetime.datetime, decimal.Decimal)):
        return (type(value).__name__, value)
    if isinstance(value, (list, tuple)):
        return tuple(_structure(each, own, depth + 1) for each in value)
    if isinstance(value, RelationalOperationElement) and depth < 16:
        return (type(value).__name__, tuple(sorted((name, _structure(each, own, depth + 1)) for name, each in vars(value).items())))
    return id(value)  # a relation, a query, anything deeper: only itself is equal to itself


_Step = TypeVar('_Step')


def _step_value(value):
    """A date or time as the step says it, so "2015-08-26" and the date of that day are one value."""
    if isinstance(value, str):
        return parse_date(value) if len(value) == 10 else parse_datetime(value)
    return value


def one_step(owner, name: str, business_date, processing_time, arguments: dict, make: Callable[[], _Step]) -> _Step:
    """The navigation ``name`` of ``owner`` given dates or values, made once for each set of them. Written again with the same
    arguments, it is the same step, so the columns and conditions read from the two come from one join, as when the step is
    held in a variable. Other arguments are another step with a join of their own. Arguments that cannot be compared, or that
    are wrong, make a step each time, which is the one that says what is wrong with them."""
    try:
        key = (name, _step_value(business_date), _step_value(processing_time),
               tuple(sorted((each, type(value).__name__, value) for each, value in arguments.items())))
        hash(key)
    except (TypeError, ValueError):
        return make()
    steps = owner.__dict__.setdefault('_steps', {})
    if key not in steps:
        steps[key] = make()
    return steps[key]


class RelatedFinder:
    """Base for generated related-finder classes that represent a traversable join.

    exists() / not_exists() return backend-agnostic operations. The relational SQL
    generator translates these to IS NOT NULL / IS NULL on the join's target column.
    """

    _rebuild: Callable[[], 'RelatedFinder']  # set by the generated class: the same navigation, built again with a join of its own

    def __init__(self, node):
        self._node = node
        self._filters: list = []
        self._filtered: dict = {}

    def filter(self, condition):
        """A copy of this navigation that reaches only the rows ``condition`` holds for, as Legend's
        ``locations->filter(f | $f.place in ['Hoboken', 'New York'])``. ``condition`` is a function of the copy, and
        says what its rows must be from the attributes of the copy: ``locations().filter(lambda each: each.place().eq('Hoboken'))``.

        The condition is in the ``ON`` of the join of the navigation, not in the ``WHERE``, so a row of the query that
        has none that holds is still there, with NULL for what the navigation reads.

        A filter with the condition of one already made on this navigation is that filtered navigation, so the columns
        read from the two are read from one join, as when the filter is written out for each column. A condition that
        says something else, or says the same another way (the values of an IN in another order), is a join of its own.
        A filter of a filtered navigation holds both conditions."""
        filtered = self._rebuild()
        filtered._filters = [*self._filters, condition]
        held = [each(filtered) for each in filtered._filters]
        key = tuple(_structure(each, filtered._node) for each in held)
        if key in self._filtered:
            return self._filtered[key]
        filtered._node.join.filter = reduce(lambda left, right: LogicalOperation(left, LogicalOperator.AND, right), held)
        self._filtered[key] = filtered
        return filtered

    def exists(self) -> ExistsOperation:
        """Return a filter matching rows where the association has a match."""
        return ExistsOperation(self._node)

    def not_exists(self) -> NotExistsOperation:
        """Return a filter matching rows where the association has no match."""
        return NotExistsOperation(self._node)

