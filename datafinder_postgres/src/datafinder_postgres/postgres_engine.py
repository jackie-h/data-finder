import datetime
import decimal
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect, register_dialect, column_types
from datafinder.pgvector_dialect import PgVector
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from datafinder.sql_generator import view_select_to_string
from model.relational import Relation
from model.view import View

import numpy as np
import pandas as pd
import pyarrow as pa
from sqlglot import exp


class _Postgres(PgVector):
    """PostgreSQL as the finders write it (with pgvector), with every identifier quoted: PostgreSQL reads an unquoted name as lower case and a quoted one
    as it is written, and the SQL we generate quotes the names it gives (``AS "ACCOUNT_ID"``) and not the ones it reads, which DuckDB takes as one name."""

    class Generator(PgVector.Generator):
        def __init__(self, **kwargs):
            kwargs.setdefault("identify", True)
            super().__init__(**kwargs)

        # PostgreSQL has ROUND(x, n) and the % operator for numeric, but not for double precision: the value is cast to DECIMAL
        TRANSFORMS = {**PgVector.Generator.TRANSFORMS,
                      exp.Round: lambda self, e: self.func("ROUND", exp.cast(e.this.copy(), "decimal") if e.args.get("decimals") is not None else e.this, e.args.get("decimals"))}

        def mod_sql(self, expression: exp.Mod) -> str:
            return self.binary(exp.Mod(this=exp.cast(expression.this.copy(), "decimal"), expression=expression.expression.copy()), "%")


register_dialect("postgresql", _Postgres)  # not "postgres", which stays sqlglot's for the SQL that is written with no engine


def _to_postgres_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                     columns: Sequence, table: Relation, op: Operation,
                     order_by: list | None = None, group_by: list | None = None,
                     limit: int | None = None, business_date_to: datetime.date | None = None,
                     distinct: bool = False, offset: int | None = None, having=None,
                     processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    generic_sql = to_sql(business_date, processing_datetime, columns, table, op,
                         order_by, group_by, limit, validate_sqlglot=False,
                         business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                         processing_datetime_to=processing_datetime_to)
    return sql_for_dialect(generic_sql, 'postgresql')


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
    def select(business_date: datetime.date, processing_datetime: datetime.datetime | datetime.date,
               columns: Sequence[Attribute], table: Relation, op: Operation,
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
    def create_view(view: View) -> None:
        """Create the view, replacing any of that name (the schema is created when it is missing)."""
        select = sql_for_dialect(view_select_to_string(view), 'postgresql')
        connection = _connection()
        with connection.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {_quoted(view.schema)}")
            cursor.execute(f"DROP VIEW IF EXISTS {_quoted(view.schema)}.{_quoted(view.name)}")
            cursor.execute(f"CREATE VIEW {_quoted(view.schema)}.{_quoted(view.name)} AS {select}")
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
