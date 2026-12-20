import datetime
import decimal
import threading
from typing import Any, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunner, sql_for_dialect, column_types
from model.relational import Condition
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy

from datafinder_clickhouse.clickhouse_dialect import ClickHouseDialect
import numpy as np
import pandas as pd
import pyarrow as pa

from model.relational import Relation
from model.view import View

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


def _arrow(session: Any, query: str, timeout_ms: int, types: Sequence[str] = ()) -> pa.Table:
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



class ClickHouseEngine(QueryRunner):
    """Runs the queries in one chDB session (ClickHouse in the process, as DuckDB is). ``session`` is a ``chdb.session.Session``, which the caller keeps and
    closes; or it is none, and the engine makes one of its own when the first query runs (``clickhouse://folder`` keeps its tables in that folder, and
    ``clickhouse://`` has none) and closes it with the engine."""

    dialect = ClickHouseDialect

    def __init__(self, session: Any = None, path: str | None = None):
        self._given = session
        self._path = path
        self._own: Any = None
        self._lock = threading.Lock()

    @classmethod
    def from_url(cls, url: str) -> 'ClickHouseEngine':
        return cls(path=url.removeprefix("clickhouse://") or None)

    @property
    def session(self) -> Any:
        with self._lock:
            if self._given is not None:
                return self._given
            if self._own is None:
                from chdb import session
                self._own = session.Session(self._path)
            return self._own

    def sql(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, business_date_to=None,
            distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> str:
        return _to_clickhouse_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                                  distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)

    def select(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, timeout_ms: int = 60_000,
               business_date_to=None, distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> DataFrame:
        query = self.sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
                         distinct=distinct, offset=offset, having=having, processing_datetime_to=processing_datetime_to)
        return ClickHouseOutput(_arrow(self.session, query, timeout_ms, column_types(columns)))

    def execute_ddl(self, statements: list[str]) -> None:
        session = self.session
        for statement in statements:
            session.query(statement)

    def read_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        query = f"SELECT * FROM {_quoted(view.schema)}.{_quoted(view.name)}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        return ClickHouseOutput(_arrow(self.session, query, timeout_ms))

    def catalog_reader(self):
        """A catalog reader that reads the tables of this engine's session."""
        from datafinder_clickhouse.clickhouse_reader import ClickHouseCatalogReader
        return ClickHouseCatalogReader(self.session)

    def close(self) -> None:
        with self._lock:
            own, self._own = self._own, None
        if own is not None:
            own.close()


class ClickHouseOutput(DataFrame):
    """Wraps the rows of a query that ClickHouse has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
