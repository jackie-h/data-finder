import datetime
import decimal
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect, column_types
from model.relational import Condition
from datafinder.pgvector_dialect import PgVector
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from datafinder.sql_generator import sql_literal, view_column_comments, view_select_to_string
from model.relational import Relation
from model.view import View

import numpy as np
import pandas as pd
import pyarrow as pa


def _to_postgres_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                     columns: Sequence, table: Relation, op: Condition,
                     order_by: list | None = None, group_by: list | None = None,
                     limit: int | None = None, business_date_to: datetime.date | None = None,
                     distinct: bool = False, offset: int | None = None, having=None,
                     processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    generic_sql = to_sql(business_date, processing_datetime, columns, table, op,
                         order_by, group_by, limit, validate_sqlglot=False,
                         business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                         processing_datetime_to=processing_datetime_to)
    return sql_for_dialect(generic_sql, PgVector, identify=True)  # PostgreSQL reads an unquoted name as lower case


def _arrow_table(names: list[str], rows: list[tuple], types: Sequence[str] = ()) -> pa.Table:
    """The rows of a query as an Arrow Table, with the types of the values the driver gave (a column with no value is of no type)."""
    def column(i: int) -> pa.Array:
        if not rows:
            return pa.array([], pa.null())
        # the driver gives a NUMERIC (the result of ROUND, or of a sum of integers) as a Decimal: the type the query has is the one it comes back as
        convert = {"DOUBLE": float, "BIGINT": int, "INT": int}.get(types[i]) if i < len(types) else None
        return pa.array([row[i] if row[i] is None or convert is None else convert(row[i]) for row in rows])
    return pa.table({name: column(i) for i, name in enumerate(names)})


_CONNECT: Callable[[], Any] | None = None


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


class PostgresConnect(QueryRunnerBase):
    """Runs the queries on PostgreSQL, through a connection that ``configure`` is given a function for (``psycopg.connect(...)``). Like the other
    QueryRunnerBase implementations it is used via the class itself (``QueryRunnerBase.register(PostgresConnect)``)."""

    @staticmethod
    def configure(connect: Callable[[], Any]) -> None:
        """Set the function that gives the connection each query runs on."""
        global _CONNECT
        _CONNECT = connect

    @staticmethod
    def sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
            columns: Sequence[Attribute], table: Relation, op: Condition,
            order_by: list | None = None, group_by: list | None = None,
            limit: int | None = None, business_date_to: datetime.date | None = None, distinct: bool = False,
            offset: int | None = None, having=None,
            processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
        return _to_postgres_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                      distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)

    @staticmethod
    def view_sql(view: View) -> str:
        return sql_for_dialect(view_select_to_string(view), PgVector, identify=True)

    @staticmethod
    def select(business_date: datetime.date, processing_datetime: datetime.datetime | datetime.date,
               columns: Sequence[Attribute], table: Relation, op: Condition,
               order_by: list | None = None, group_by: list | None = None,
               limit: int | None = None, timeout_ms: int = 60_000,
               business_date_to: datetime.date | None = None, distinct: bool = False,
               offset: int | None = None, having=None,
               processing_datetime_to: datetime.datetime | datetime.date | None = None) -> DataFrame:
        query = _to_postgres_sql(business_date, processing_datetime, columns, table, op,
                                 order_by, group_by, limit, business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                                 processing_datetime_to=processing_datetime_to)
        return _run(query, timeout_ms, column_types(columns))

    @staticmethod
    def view_ddl(view: View, comments: bool = False) -> list[str]:
        # not CREATE OR REPLACE VIEW: PostgreSQL replaces a view only when it keeps the columns it has (their names, order and types) and adds to the end,
        # and a view of the same name with other columns is an error ("cannot drop columns from view", "cannot change name of view column")
        name = f"{_quoted(view.schema)}.{_quoted(view.name)}"
        statements = [f"CREATE SCHEMA IF NOT EXISTS {_quoted(view.schema)}", f"DROP VIEW IF EXISTS {name}",
                      f"CREATE VIEW {name} AS {PostgresConnect.view_sql(view)}"]
        if comments:
            statements += [f"COMMENT ON COLUMN {name}.{_quoted(column)} IS {sql_literal(text)}" for column, text in view_column_comments(view)]
        return statements

    @staticmethod
    def create_view(view: View, comments: bool = False) -> None:
        """Create the view, replacing any of that name (the schema is created when it is missing)."""
        statements = PostgresConnect.view_ddl(view, comments)
        connection = _connection()
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)
        connection.commit()
        connection.close()

    @staticmethod
    def select_view(view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        query = f"SELECT * FROM {_quoted(view.schema)}.{_quoted(view.name)}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        return _run(query, timeout_ms)


def _connection():
    connect = _CONNECT
    if connect is None:
        raise RuntimeError("PostgresConnect.configure(connect) must be called before use")
    return connect()


def _run(query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
    connection = _connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SET statement_timeout = {int(timeout_ms)}")
            cursor.execute(query)
            names = [description[0] for description in cursor.description]
            rows = cursor.fetchall()
    except Exception as error:
        if type(error).__name__ == "QueryCanceled":  # the statement timeout
            raise TimeoutError(f"Query exceeded {timeout_ms}ms timeout") from error
        error.add_note(f"SQL: {query}")
        raise
    finally:
        connection.close()
    return PostgresOutput(_arrow_table(names, rows, types if len(types) == len(names) else ()))


class PostgresOutput(DataFrame):
    """Wraps the rows of a query that PostgreSQL has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
