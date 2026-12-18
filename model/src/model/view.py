import datetime
import re
from dataclasses import dataclass
from typing import Literal, Sequence

from model.milestoning import MilestonedTable
from model.relational import QuerySpecification, NamedRelation, Alias, Table, Column, Condition, Operation, NoOperation, \
    LogicalOperation, ComparisonOperation, UnaryOperation, AggregateOperation, WindowFunctionOperation, \
    CountAllOperation, ArithmeticOperation

_IDENTIFIER = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


class ViewDefinitionError(ValueError):
    """Raised when a view definition can't be made reproducible or unambiguous."""


def _check_identifier(kind: str, value: str) -> None:
    if not isinstance(value, str) or not _IDENTIFIER.match(value):
        raise ViewDefinitionError(f'{kind} must be a plain identifier (letters, digits and underscores), but "{value}" was given')


def contains_aggregate_or_window(op) -> bool:
    """True when ``op`` holds an aggregate, window function or count."""
    if isinstance(op, (AggregateOperation, WindowFunctionOperation, CountAllOperation)):
        return True
    if isinstance(op, (LogicalOperation, ComparisonOperation, ArithmeticOperation)):
        return contains_aggregate_or_window(op.left) or contains_aggregate_or_window(op.right)
    if isinstance(op, (UnaryOperation, Alias)):
        return contains_aggregate_or_window(op.element)
    return False


def contains_aggregate(op) -> bool:
    """True when ``op`` collapses rows: an aggregate or a count. Window functions keep every row, and so does an aggregate
    over a window (``max().over()``)."""
    if isinstance(op, AggregateOperation):
        return op.window is None
    if isinstance(op, CountAllOperation):
        return True
    if isinstance(op, (LogicalOperation, ComparisonOperation, ArithmeticOperation)):  # sum(price) / 7.0 collapses the rows
        return contains_aggregate(op.left) or contains_aggregate(op.right)
    if isinstance(op, (UnaryOperation, Alias)):
        return contains_aggregate(op.element)
    return False


class View(QuerySpecification, NamedRelation):
    """A SQL view definition: a named relation defined by a query specification over a root table, with no dates.

    A view can hold what ANSI SQL allows in a view's query expression, which is everything a
    QuerySpecification has: joins, a filter, grouping, aggregates and window functions. It has no
    ORDER BY or row limit.

    Its columns are the projection plus the root table's milestoning columns, so consumers choose the point in
    time when they query it. If the view is grouped, the root's milestoning columns are grouped by too, so each
    group is a set of rows with the same validity.

    Construction checks what can be checked from the definition alone. Whether its joins can be pinned to the
    root row's point in time depends on how the joins are resolved, so that is checked by the SQL generator
    (see datafinder.sql_generator.check_view_joins).
    """
    table: Table  # a view is over a table, not over another query

    def __init__(self, name: str, schema: str, table: Table, projection: Sequence[Alias],
                 filter: Condition | None = None, group_by: list | None = None):
        _check_identifier('View name', name)
        _check_identifier('Schema name', schema)
        self.projection = tuple(projection)
        milestoning = table.milestoning_columns.columns() if isinstance(table, MilestonedTable) else []
        milestoning_aliases = [Alias(Column(c.name, c.type, table), c.name) for c in milestoning]
        self._columns = [*self.projection, *milestoning_aliases]
        NamedRelation.__init__(self, name, self._columns)

        group_by = list(group_by or [])
        self.declared_group_by = list(group_by)  # what was given, before the validity columns are added to a grouped view
        if group_by or any(contains_aggregate(column) for column in self.projection):
            group_by += [alias.element for alias in milestoning_aliases]
        QuerySpecification.__init__(self, self._columns, NoOperation() if filter is None else filter, group_by, table)
        self.name = name
        self.schema = schema
        self._validate()

    @property
    def qualified_name(self) -> str:
        return self.schema + '.' + self.name

    def column_names(self) -> list[str]:
        """Projected column names followed by the root's milestoning columns."""
        return [alias.name for alias in self._columns]

    def _validate(self) -> None:
        if not self.projection:
            raise ViewDefinitionError("A view needs at least one projected column")
        for column in self.projection:
            if not isinstance(column, Alias):
                raise ViewDefinitionError(f"Every projected column needs a name, not a bare {type(column).__name__}")
        if contains_aggregate_or_window(self.filter):
            raise ViewDefinitionError("A view's filter can't contain aggregates, windows or counts")
        if any(contains_aggregate_or_window(expression) for expression in self.group_by):
            raise ViewDefinitionError("A view can't group by aggregates, windows or counts")

        names = [n.lower() for n in self.column_names()]
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ViewDefinitionError(f"Projected columns resolve to the same name: {duplicates}")


@dataclass(frozen=True)
class Refresh:
    """When a materialized view is brought up to date with the tables it reads. A backend supports some of these and refuses the others, and says so when
    the DDL is written (see ``ViewDdl.refresh_kinds``).

    ``manual`` is on request (the default: nothing in the DDL), ``every`` on a schedule of hours, days or weeks, ``on_cron`` on a Quartz cron schedule
    (six fields, in a time zone), ``on_update`` when a table it reads changes (at most as often as ``at_most_every``), and ``on_commit`` when a
    transaction commits.
    """

    kind: Literal["manual", "every", "cron", "on_update", "on_commit"]
    period: tuple[int, str] | None = None  # for ``every``: how many, of "hour", "day" or "week"
    cron: str | None = None
    time_zone: str | None = None
    at_most_every: datetime.timedelta | None = None

    @staticmethod
    def manual() -> "Refresh":
        return Refresh("manual")

    @staticmethod
    def every(*, hours: int | None = None, days: int | None = None, weeks: int | None = None) -> "Refresh":
        """On a schedule of every so many hours, days or weeks: give one of them."""
        given = {unit: n for unit, n in (("hour", hours), ("day", days), ("week", weeks)) if n is not None}
        if len(given) != 1:
            raise ValueError(f"A schedule is every so many hours, days or weeks, one of them, but {len(given)} were given")
        (unit, n), = given.items()
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise ValueError(f"A schedule is every one or more {unit}s, but {n!r} was given")
        return Refresh("every", period=(n, unit))

    @staticmethod
    def on_cron(cron: str, time_zone: str) -> "Refresh":
        """On a Quartz cron schedule: seconds, minutes, hours, day of month, month and day of week, with ``?`` for the day field that is not used."""
        if len(cron.split()) != 6:
            raise ValueError(f'A cron schedule has six fields (seconds minutes hours day-of-month month day-of-week), but "{cron}" was given')
        if not time_zone.strip():
            raise ValueError("A cron schedule needs a time zone")
        return Refresh("cron", cron=cron, time_zone=time_zone)

    @staticmethod
    def on_update(at_most_every: datetime.timedelta | None = None) -> "Refresh":
        """When a table the view reads changes, and no more often than ``at_most_every`` (at least a minute) when it is given."""
        if at_most_every is not None and at_most_every < datetime.timedelta(minutes=1):
            raise ValueError(f"A refresh on update is at most every minute or longer, but {at_most_every} was given")
        return Refresh("on_update", at_most_every=at_most_every)

    @staticmethod
    def on_commit() -> "Refresh":
        return Refresh("on_commit")


class MaterializedView(View):
    """A view whose rows are stored, as of when it was refreshed: the same definition as a ``View``, and the ``refresh`` that says when it is brought up
    to date. What its rows hold is a snapshot, so a function of the time (``now()``) is as of the refresh."""

    def __init__(self, name: str, schema: str, table: Table, projection: Sequence[Alias],
                 filter: Condition | None = None, group_by: list | None = None, refresh: Refresh | None = None):
        super().__init__(name, schema, table, projection, filter, group_by)
        self.refresh = refresh or Refresh.manual()
