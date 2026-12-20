import datetime
import threading
from typing import Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunner, sql_for_dialect
from model.relational import Condition
from datafinder_duckdb.duckdb_dialect import DuckDBDialect
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy, interrupt_after

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa

from model.relational import Relation
from model.view import View


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'



class DuckDbEngine(QueryRunner):
    """Runs queries on one DuckDB database, which it opens when the first query runs and closes with ``close``. A ``MappingRuntime`` holds one for each
    store it has a connection for (``duckdb://file.db``, ``duckdb:///absolute/file.db`` or ``duckdb://:memory:``).

    ``database`` is the path of the file, or a connection that is open, which the caller keeps and closes. Each query runs on a cursor of the connection, which has
    its own state and so is safe to use from another thread."""
    dialect = DuckDBDialect

    def __init__(self, database: str | duckdb.DuckDBPyConnection = "test.db"):
        self._database = database
        self._connection: duckdb.DuckDBPyConnection | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_url(cls, url: str) -> 'DuckDbEngine':
        return cls(url.removeprefix("duckdb://") or ":memory:")

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        with self._lock:
            if self._connection is None:
                self._connection = duckdb.connect(self._database) if isinstance(self._database, str) else self._database
            return self._connection

    def sql(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, business_date_to=None,
            distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> str:
        query = to_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                       distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return sql_for_dialect(query, DuckDBDialect)

    def select(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, timeout_ms: int = 60_000,
               business_date_to=None, distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> DataFrame:
        cursor = self.connection.cursor()
        query = self.sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                         distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return DuckDbOutput(cursor, cursor.sql(query), timeout_ms)

    def execute_ddl(self, statements: list[str]) -> None:
        cursor = self.connection.cursor()
        for statement in statements:
            cursor.execute(statement)

    def read_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        cursor = self.connection.cursor()
        query = f"SELECT * FROM {view.qualified_name}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        return DuckDbOutput(cursor, cursor.sql(query), timeout_ms)

    def catalog_reader(self):
        """A catalog reader that reads this engine's database."""
        from datafinder_duckdb.duckdb_reader import DuckDBCatalogReader
        return DuckDBCatalogReader(self.connection)

    def close(self) -> None:
        with self._lock:
            connection, self._connection = self._connection, None
        if connection is not None and isinstance(self._database, str):
            connection.close()


class DuckDbOutput(DataFrame):
    """Wraps an unmaterialized DuckDB relation. Materializes at most once, into a cached
    PyArrow Table (not a pandas DataFrame) — to_pandas() and to_numpy() each convert that
    independently, using Arrow-backed nullable dtypes so a NULL doesn't silently upcast e.g.
    an integer column to float64, without to_numpy() ever allocating a DataFrame it doesn't
    need."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, relation: duckdb.DuckDBPyRelation, timeout_ms: int):
        self.__conn = conn
        self.__relation = relation
        self.__timeout_ms = timeout_ms
        self.__arrow: pa.Table | None = None

    def __materialize(self) -> pa.Table:
        arrow = self.__arrow
        if arrow is None:
            try:
                with interrupt_after(self.__timeout_ms, self.__conn.interrupt):
                    arrow = self.__relation.to_arrow_table()
            except duckdb.InterruptException:
                raise TimeoutError(f"Query exceeded {self.__timeout_ms}ms timeout")
            self.__arrow = arrow
        return arrow

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self.__materialize())

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self.__materialize())
