"""The DDL of a view: the statements that create it, as a database writes them around the view's SELECT.

The SELECT is written as any query is (planned, then spelled by the dialect). What is left, and differs between databases, is small: how a schema is made,
how a view of that name is replaced (``CREATE OR REPLACE VIEW``, or a drop and a create), and how a column is given its comment. ``ViewDdl`` writes the
usual forms, and a database that differs gives its dialect a subclass in its own ``VIEW_DDL``: ``sql_generator.view_statements`` takes it from there.
"""
from typing import Any, Sequence

from sqlglot import exp

from model.view import Refresh

MATERIALIZED_VIEWS_UNSUPPORTED = "This backend does not support materialized views"
_REFRESH_WHEN = {"every": "on a schedule", "cron": "on a cron schedule", "on_update": "when its tables change", "on_commit": "when a transaction commits"}


class ViewDdl:
    # Quote every identifier of the SELECT, for a database that reads a quoted name as it is written and an unquoted one in one case (PostgreSQL's lower,
    # Oracle's upper), as the SQL quotes the names it gives.
    identify = False
    # The kinds of ``Refresh`` a materialized view of this database can have. None: the database has no materialized views, and asking for one is refused.
    refresh_kinds: frozenset[str] = frozenset()

    def __init__(self, dialect: Any = None):
        self.dialect = dialect

    def quote(self, identifier: str) -> str:
        return exp.to_identifier(identifier, quoted=True).sql(dialect=self.dialect)

    def literal(self, text: str) -> str:
        """``text`` as a string of SQL."""
        return "'" + text.replace("'", "''") + "'"

    def schema(self, schema: str) -> list[str]:
        """The statements that make the schema when it is missing."""
        return [f"CREATE SCHEMA IF NOT EXISTS {self.quote(schema)}"]

    def create(self, name: str, select: str, columns: Sequence[str], comments: dict[str, str]) -> list[str]:
        """The statements that create the view ``name`` of ``select``, replacing a view of that name. ``comments`` is the description of each column that
        has one, when the view is to be commented, for a database that writes them into the CREATE."""
        return [f"CREATE OR REPLACE VIEW {name} AS {select}"]

    def comments(self, name: str, comments: dict[str, str]) -> list[str]:
        """The statements, after the view is created, that give its columns their comments."""
        return [f"COMMENT ON COLUMN {name}.{self.quote(column)} IS {self.literal(text)}" for column, text in comments.items()]

    def materialized_schema(self, schema: str) -> list[str]:
        """The statements that make the schema, and what a materialized view in it needs of it."""
        return self.schema(schema)

    def create_materialized(self, name: str, select: str, refresh: Refresh) -> list[str]:
        """The statements that create the materialized view ``name`` of ``select`` that is refreshed as ``refresh``, replacing one of that name."""
        raise NotImplementedError(MATERIALIZED_VIEWS_UNSUPPORTED)

    def materialized_statements(self, schema: str, view: str, select: str, comments: dict[str, str], refresh: Refresh) -> list[str]:
        if not self.refresh_kinds:
            raise NotImplementedError(MATERIALIZED_VIEWS_UNSUPPORTED)
        if refresh.kind != "manual" and refresh.kind not in self.refresh_kinds:
            raise NotImplementedError(f"This backend does not support a materialized view that is refreshed {_REFRESH_WHEN[refresh.kind]}")
        name = f"{self.quote(schema)}.{self.quote(view)}"
        return [*self.materialized_schema(schema), *self.create_materialized(name, select, refresh), *self.comments(name, comments)]

    def statements(self, schema: str, view: str, select: str, columns: Sequence[str], comments: dict[str, str]) -> list[str]:
        name = f"{self.quote(schema)}.{self.quote(view)}"
        return [*self.schema(schema), *self.create(name, select, columns, comments), *self.comments(name, comments)]
