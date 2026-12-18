import datetime
from typing import Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect
from model.relational import Condition
from datafinder_duckdb.duckdb_dialect import DuckDBDialect
from datafinder.sql_generator import sql_literal, view_column_comments, view_select_to_string
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy, interrupt_after

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa

from model.relational import Relation
from model.view import View


def _connect() -> duckdb.DuckDBPyConnection:
    return duckdb.connect('test.db')


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


class DuckDbConnect(QueryRunnerBase):

    @staticmethod
    def sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None, columns: Sequence[Attribute],
            table: Relation, op: Condition, order_by: list | None = None, group_by: list | None = None,
            limit: int | None = None, business_date_to: datetime.date | None = None, distinct: bool = False,
            offset: int | None = None, having=None,
            processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
        query = to_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to, distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return sql_for_dialect(query, DuckDBDialect)

    @staticmethod
    def view_sql(view: View) -> str:
        return sql_for_dialect(view_select_to_string(view), DuckDBDialect)

    @staticmethod
    def select(business_date: datetime.date, processing_datetime: datetime.datetime | datetime.date, columns: Sequence[Attribute],
               table: Relation, op: Condition, order_by: list | None = None, group_by: list | None = None,
               limit: int | None = None, timeout_ms: int = 60_000, business_date_to: datetime.date | None = None, distinct: bool = False,
               offset: int | None = None, having=None,
               processing_datetime_to: datetime.datetime | datetime.date | None = None) -> DataFrame:
        conn = _connect()
        query = DuckDbConnect.sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                                  distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        print(query)
        # conn.sql() only builds the query plan — nothing executes (and no pandas DataFrame
        # gets built) until DuckDbOutput actually materializes it, driven by which of
        # to_pandas()/to_numpy() the caller asks for.
        relation = conn.sql(query)
        return DuckDbOutput(conn, relation, timeout_ms)

    @staticmethod
    def view_ddl(view: View, comments: bool = False) -> list[str]:
        name = f"{_quoted(view.schema)}.{_quoted(view.name)}"
        statements = [f"CREATE SCHEMA IF NOT EXISTS {_quoted(view.schema)}", f"CREATE OR REPLACE VIEW {name} AS {DuckDbConnect.view_sql(view)}"]
        if comments:
            statements += [f"COMMENT ON COLUMN {name}.{_quoted(column)} IS {sql_literal(text)}" for column, text in view_column_comments(view)]
        return statements

    @staticmethod
    def create_view(view: View, comments: bool = False) -> None:
        """Create the view in DuckDB, replacing any view of that name (the schema is created when it is missing, and kept when it is there)."""
        conn = _connect()
        for statement in DuckDbConnect.view_ddl(view, comments):
            conn.execute(statement)

    @staticmethod
    def select_view(view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        conn = _connect()
        query = f"SELECT * FROM {view.qualified_name}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        return DuckDbOutput(conn, conn.sql(query), timeout_ms)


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
