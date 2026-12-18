"""The SQL of a query or a view: the query is planned (``sql_planner``: resolved against the tables it reads) and then written (``sql_strings``)."""
import datetime
from typing import Sequence

import sqlglot
import sqlglot.errors
from sqlglot.dialects.dialect import Dialect

from datafinder.sql_planner import plan_query
from datafinder.sql_query_builder import _AsColumns, _apply_join_filters, build_as_of_join_condition, build_query_specification, check_view_joins
from datafinder.sql_strings import SOURCE_DIALECT, query_to_string, sql_for_dialect
from datafinder.view_ddl import ViewDdl
from model.relational import Column, ColumnWithJoin, QuerySpecification
from model.view import MaterializedView, View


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
    sql = query_to_string(plan_query(query))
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


def view_sql_to_string(view: View, dialect: 'str | type[Dialect] | None' = None) -> str:
    """``CREATE OR REPLACE VIEW`` DDL for the view, in the SQL the generator writes (Postgres) or transpiled to ``dialect``: a sqlglot dialect by name, or
    the class an engine defines for its database (``DatabricksDialect``), which is where that database's fixes are."""
    sql = f"CREATE OR REPLACE VIEW {view.qualified_name} AS " + view_select_to_string(view)
    if dialect is None:
        sqlglot.transpile(sql, read=SOURCE_DIALECT, error_level=sqlglot.ErrorLevel.RAISE)
        return sql
    return sql_for_dialect(sql, dialect)


def view_column_comments(view: View) -> list[tuple[str, str]]:
    """The ``(view column, description)`` of each column of the view that has one, the text of its ``COMMENT``: the description its alias was given, else
    that of the plain column it is. A computed column (an aggregate, an expression) has one only when it was described, and the milestoning columns the
    view adds have none."""
    comments = []
    for alias in view.projection:
        if alias.description and alias.description.strip():
            comments.append((alias.name, alias.description))
            continue
        element = _AsColumns().element(alias.element)
        column = element.column if isinstance(element, ColumnWithJoin) else element
        if isinstance(column, Column) and column.description and column.description.strip():
            comments.append((alias.name, column.description))
    return comments


def view_statements(view: View, dialect: 'str | type[Dialect] | None' = None, comments: bool = False) -> list[str]:
    """The statements that create the view, in order: its schema, the view of its SELECT (replacing one of that name), and with ``comments`` the comment of
    each column that has a description. They are written as the SQL of a query is: the SELECT is planned and then spelled by ``dialect`` (a sqlglot dialect
    by name, or the class an engine defines for its database), and the DDL around it is that of the dialect's ``VIEW_DDL`` when it has one. With no
    dialect they are in the generic SQL the generator writes. A materialized view is created as the dialect's database has it, and refused (``NotImplementedError``)
    by one that has none, or none refreshed as asked."""
    ddl = getattr(dialect, "VIEW_DDL", ViewDdl)(dialect)
    select = view_select_to_string(view)
    if dialect is None:
        sqlglot.transpile(select, read=SOURCE_DIALECT, error_level=sqlglot.ErrorLevel.RAISE)
    else:
        select = sql_for_dialect(select, dialect, identify=ddl.identify)
    described = dict(view_column_comments(view)) if comments else {}
    if isinstance(view, MaterializedView):
        return ddl.materialized_statements(view.schema, view.name, select, described, view.refresh)
    return ddl.statements(view.schema, view.name, select, view.column_names(), described)
