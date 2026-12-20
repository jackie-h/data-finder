import datetime
import decimal
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunner, sql_for_dialect, column_types
from datafinder.pool import ConnectionPool
from model.relational import Condition
from datafinder_postgres.postgres_dialect import PgVector
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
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


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'



def _run_on(connection: Any, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
    """The rows of ``query`` on this connection, which is left open."""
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
    return PostgresOutput(_arrow_table(names, rows, types if len(types) == len(names) else ()))


class PostgresEngine(QueryRunner):
    """Runs the queries on one PostgreSQL database, through a pool of connections that opens none until a query runs and closes those nobody has used for
    ``idle_timeout`` seconds. ``connection`` is a URL (``postgresql://user:password@host/db``) or a function that gives a connection
    (``lambda: psycopg.connect(...)``). A ``MappingRuntime`` holds one for each data store it has a connection for."""

    dialect = PgVector

    def __init__(self, connection: Callable[[], Any] | str, max_size: int = 4, idle_timeout: float = 60.0):
        if isinstance(connection, str):
            url = connection

            def connect() -> Any:
                import psycopg
                return psycopg.connect(url)
        else:
            connect = connection
        self._url = connection if isinstance(connection, str) else None
        self.pool = ConnectionPool(connect, max_size, idle_timeout)

    @classmethod
    def from_url(cls, url: str) -> 'PostgresEngine':
        return cls(url)

    def sql(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, business_date_to=None,
            distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> str:
        return _to_postgres_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                                distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)

    def select(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, timeout_ms: int = 60_000,
               business_date_to=None, distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> DataFrame:
        query = self.sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                         distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        with self.pool.connection() as connection:
            return _run_on(connection, query, timeout_ms, column_types(columns))

    def execute_ddl(self, statements: list[str]) -> None:
        with self.pool.connection() as connection:
            with connection.cursor() as cursor:
                for statement in statements:
                    cursor.execute(statement)
            connection.commit()

    def read_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        query = f"SELECT * FROM {_quoted(view.schema)}.{_quoted(view.name)}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        with self.pool.connection() as connection:
            return _run_on(connection, query, timeout_ms)

    def catalog_reader(self):
        """A catalog reader of this database (it opens its own connection from the URL, or uses the pool's function)."""
        from datafinder_postgres.postgres_reader import PostgresCatalogReader
        if self._url is None:
            raise NotImplementedError("A catalog reader is made from a URL: this engine was given a function that connects")
        return PostgresCatalogReader(self._url)

    def close(self) -> None:
        self.pool.close()


class PostgresOutput(DataFrame):
    """Wraps the rows of a query that PostgreSQL has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
