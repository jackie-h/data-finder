import datetime
import decimal
from typing import Any, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect, column_types
from model.relational import Condition
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from datafinder.sql_generator import sql_literal, view_column_comments, view_select_to_string

from datafinder_clickhouse.clickhouse_dialect import ClickHouseDialect
import numpy as np
import pandas as pd
import pyarrow as pa

from model.relational import Relation
from model.view import View

_SESSION: Any = None


def _session() -> Any:
    """The chDB session the queries run in (ClickHouse in the process, as DuckDB is): ``configure`` gives one, or a session of its own with no files is made."""
    global _SESSION
    if _SESSION is None:
        from chdb import session
        _SESSION = session.Session()
    return _SESSION


def _quoted(identifier: str) -> str:
    return '`' + identifier.replace('`', '\\`') + '`'


def _to_clickhouse_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                       columns: Sequence, table: Relation, op: Condition,
                       order_by: list | None = None, group_by: list | None = None,
                       limit: int | None = None, business_date_to: datetime.date | None = None,
                       distinct: bool = False, offset: int | None = None, having=None,
                       processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    generic_sql = to_sql(business_date, processing_datetime, columns, table, op,
                         order_by, group_by, limit, validate_sqlglot=False,
                         business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                         processing_datetime_to=processing_datetime_to)
    return sql_for_dialect(generic_sql, ClickHouseDialect)


def _arrow(query: str, timeout_ms: int, types: Sequence[str] = ()) -> pa.Table:
    session = _session()
    try:
        session.query("SET session_timezone = 'UTC'")  # a timestamp has no zone in the specs
        # a LEFT JOIN row with no match is NULL in every column, as in SQL; ClickHouse's default fills a column that is not Nullable with 0 or '' instead
        session.query("SET join_use_nulls = 1")
        session.query(f"SET max_execution_time = {max(timeout_ms / 1000, 0.001)}")
        table = session.query(query, "ArrowTable")
    except Exception as error:
        if "TIMEOUT_EXCEEDED" in str(error):
            raise TimeoutError(f"Query exceeded {timeout_ms}ms timeout") from error
        error.add_note(f"SQL: {query}")
        raise
    kinds = types if len(types) == table.num_columns else [""] * table.num_columns
    return pa.table({name: _converted(column, kind) for name, column, kind in zip(table.column_names, table.columns, kinds)})


def _converted(column: pa.ChunkedArray, kind: str) -> pa.ChunkedArray | pa.Array:
    """A column as the type the query has: a boolean comes as a UInt8 when it is the result of a comparison, a timestamp has the zone of the session (UTC)
    that the specs have none of, a DECIMAL as a float, and the difference of two timestamps as the seconds, a Decimal, where it is an interval."""
    if kind == "BOOLEAN" and not pa.types.is_boolean(column.type):
        return column.cast(pa.bool_())
    if pa.types.is_timestamp(column.type) and column.type.tz is not None:
        return column.cast(pa.timestamp(column.type.unit))
    values = None
    if kind == "INTERVAL":
        values = [None if v is None else datetime.timedelta(seconds=float(v)) for v in column.to_pylist()]
    elif kind.startswith("DECIMAL"):
        values = [None if v is None else decimal.Decimal(str(v)) for v in column.to_pylist()]
    return pa.array(values) if values is not None else column


class ClickHouseConnect(QueryRunnerBase):

    @staticmethod
    def configure(session: Any) -> None:
        """Run the queries in this chDB session (``chdb.session.Session(path)``), whose tables and views the queries read."""
        global _SESSION
        _SESSION = session

    @staticmethod
    def sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
            columns: Sequence[Attribute], table: Relation, op: Condition,
            order_by: list | None = None, group_by: list | None = None,
            limit: int | None = None, business_date_to: datetime.date | None = None, distinct: bool = False,
            offset: int | None = None, having=None,
            processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
        return _to_clickhouse_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                      distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)

    @staticmethod
    def view_sql(view: View) -> str:
        return sql_for_dialect(view_select_to_string(view), ClickHouseDialect)

    @staticmethod
    def select(business_date: datetime.date, processing_datetime: datetime.datetime | datetime.date, columns: Sequence[Attribute],
               table: Relation, op: Condition, order_by: list | None = None, group_by: list | None = None,
               limit: int | None = None, timeout_ms: int = 60_000, business_date_to: datetime.date | None = None, distinct: bool = False,
               offset: int | None = None, having=None,
               processing_datetime_to: datetime.datetime | datetime.date | None = None) -> DataFrame:
        query = _to_clickhouse_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                                   distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return ClickHouseOutput(_arrow(query, timeout_ms, column_types(columns)))

    @staticmethod
    def view_ddl(view: View, comments: bool = False) -> list[str]:
        name = f"{_quoted(view.schema)}.{_quoted(view.name)}"
        statements = [f"CREATE DATABASE IF NOT EXISTS {_quoted(view.schema)}", f"CREATE OR REPLACE VIEW {name} AS {ClickHouseConnect.view_sql(view)}"]
        if comments:  # ClickHouse comments a view's column with ALTER, there is no COMMENT ON
            statements += [f"ALTER TABLE {name} MODIFY COLUMN {_quoted(column)} COMMENT {sql_literal(text)}" for column, text in view_column_comments(view)]
        return statements

    @staticmethod
    def create_view(view: View, comments: bool = False) -> None:
        """Create the view, replacing any of that name (the database is created when it is missing)."""
        session = _session()
        for statement in ClickHouseConnect.view_ddl(view, comments):
            session.query(statement)

    @staticmethod
    def select_view(view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        query = f"SELECT * FROM {_quoted(view.schema)}.{_quoted(view.name)}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        return ClickHouseOutput(_arrow(query, timeout_ms))


class ClickHouseOutput(DataFrame):
    """Wraps the rows of a query that ClickHouse has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
