import datetime
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect, register_dialect
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from model.relational import Relation

import numpy as np
import pandas as pd
import pyarrow as pa
from sqlglot.dialects.oracle import Oracle
from sqlglot.generators.oracle import OracleGenerator


class _Oracle(Oracle):
    """Oracle as sqlglot writes it, with every identifier quoted: Oracle reads an unquoted name as upper case and a quoted one as it is written, and the SQL we
    generate quotes the names it gives (``AS "firm_id"``) and not the ones it reads, which DuckDB and Postgres take as one name."""

    class Generator(OracleGenerator):
        def __init__(self, **kwargs):
            kwargs.setdefault("identify", True)
            super().__init__(**kwargs)


register_dialect("oracle", _Oracle)


def _to_oracle_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                   columns: Sequence, table: Relation, op: Operation,
                   order_by: list | None = None, group_by: list | None = None,
                   limit: int | None = None, business_date_to: datetime.date | None = None,
                   distinct: bool = False, offset: int | None = None, having=None,
                   processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    generic_sql = to_sql(business_date, processing_datetime, columns, table, op,
                         order_by, group_by, limit, validate_sqlglot=False,
                         business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                         processing_datetime_to=processing_datetime_to)
    return sql_for_dialect(generic_sql, 'oracle')


def _arrow_table(names: list[str], rows: list[tuple]) -> pa.Table:
    """The rows of a query as an Arrow Table, with the types of the values the driver gave: a column with no value is of no type."""
    return pa.table({name: pa.array([row[i] for row in rows]) for i, name in enumerate(names)}) if rows else pa.table({name: pa.array([], pa.null()) for name in names})


_CONNECT: Callable[[], Any] | None = None


class OracleConnect(QueryRunnerBase):
    """Runs the queries on Oracle, through a connection that ``configure`` is given a function for (``oracledb.connect(...)``). Like the other
    QueryRunnerBase implementations it is used via the class itself (``QueryRunnerBase.register(OracleConnect)``)."""

    @staticmethod
    def configure(connect: Callable[[], Any]) -> None:
        """Set the function that gives the connection select() runs its queries on."""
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
        connect = _CONNECT
        if connect is None:
            raise RuntimeError("OracleConnect.configure(connect) must be called before use")
        query = _to_oracle_sql(business_date, processing_datetime, columns, table, op,
                               order_by, group_by, limit, business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                               processing_datetime_to=processing_datetime_to)
        connection = connect()
        connection.call_timeout = timeout_ms
        try:
            with connection.cursor() as cursor:
                # the SQL has dates and timestamps as text, as ISO 8601 has them, which Oracle reads as the formats of its session say
                cursor.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD' NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'")
                cursor.execute(query)
                names = [description[0] for description in cursor.description]
                rows = cursor.fetchall()
        except Exception as error:
            if "DPY-4024" in str(error):  # oracledb's call timeout
                raise TimeoutError(f"Query exceeded {timeout_ms}ms timeout") from error
            error.add_note(f"SQL: {query}")
            raise
        return OracleOutput(_arrow_table(names, rows))


class OracleOutput(DataFrame):
    """Wraps the rows of a query that Oracle has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
