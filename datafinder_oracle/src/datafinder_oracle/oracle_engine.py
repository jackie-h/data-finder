import datetime
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunnerBase, sql_for_dialect, register_dialect
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from model.relational import Relation

import numpy as np
import pandas as pd
import pyarrow as pa
from sqlglot import exp
from sqlglot.dialects.oracle import Oracle
from sqlglot.generators.oracle import OracleGenerator


class _Oracle(Oracle):
    """Oracle as sqlglot writes it, with every identifier quoted: Oracle reads an unquoted name as upper case and a quoted one as it is written, and the SQL we
    generate quotes the names it gives (``AS "firm_id"``) and not the ones it reads, which DuckDB and Postgres take as one name."""

    class Generator(OracleGenerator):
        def __init__(self, **kwargs):
            kwargs.setdefault("identify", True)
            super().__init__(**kwargs)

        # Oracle has no LEFT, RIGHT or REPEAT. A result of no characters is NULL in Oracle, as '' is.
        def left_sql(self, expression: exp.Left) -> str:
            return self.func("SUBSTR", expression.this, exp.Literal.number(1), expression.expression)

        def right_sql(self, expression: exp.Right) -> str:
            # the start is clamped to 1, so a count over the length gives the whole string and a count of 0 starts after the end
            start = exp.Greatest(this=exp.Length(this=expression.this.copy()) - expression.expression.copy() + 1, expressions=[exp.Literal.number(1)])
            return self.func("SUBSTR", expression.this, start)

        # EXTRACT in Oracle has no QUARTER, WEEK, ISODOW, DOY or EPOCH: TO_CHAR has them as format elements, and an interval has its parts to add up
        _TO_CHAR_FIELDS = {"QUARTER": "Q", "WEEK": "IW", "ISODOW": "ID", "DOY": "DDD"}

        def extract_sql(self, expression: exp.Extract) -> str:
            field = expression.name.upper()
            value = expression.expression
            if field in self._TO_CHAR_FIELDS:
                return self.sql(exp.func("TO_NUMBER", exp.func("TO_CHAR", value.copy(), exp.Literal.string(self._TO_CHAR_FIELDS[field]))))
            if field == "EPOCH":
                inner = value.this if isinstance(value, exp.Paren) else value
                if isinstance(inner, exp.Sub):  # the seconds of an interval, from the difference of two timestamps (a DATE minus a DATE is a number in Oracle)
                    interval = exp.Paren(this=exp.Sub(this=exp.cast(inner.this.copy(), "timestamp"), expression=exp.cast(inner.expression.copy(), "timestamp")))
                else:  # the seconds since 1970
                    interval = exp.Paren(this=exp.Sub(this=exp.cast(value.copy(), "timestamp"), expression=exp.cast(exp.Literal.string("1970-01-01 00:00:00"), "timestamp")))
                part = lambda name: exp.Extract(this=exp.var(name), expression=interval.copy())  # noqa: E731
                seconds = exp.Add(this=exp.Add(this=exp.Mul(this=part("DAY"), expression=exp.Literal.number(86400)), expression=exp.Mul(this=part("HOUR"), expression=exp.Literal.number(3600))),
                                  expression=exp.Add(this=exp.Mul(this=part("MINUTE"), expression=exp.Literal.number(60)), expression=part("SECOND")))
                return self.sql(exp.Paren(this=seconds))
            return super().extract_sql(expression)

        _TRUNC_FORMATS = {"YEAR": "YYYY", "QUARTER": "Q", "MONTH": "MM", "WEEK": "IW", "DAY": "DD", "HOUR": "HH24", "MINUTE": "MI"}

        def timestamptrunc_sql(self, expression: exp.TimestampTrunc) -> str:
            # Oracle's TRUNC takes a format element: a week starts on a Monday (IW), as in Postgres. It has none for seconds, which are the whole seconds added to the minute
            unit = expression.text("unit").upper()
            if unit == "SECOND":
                value = exp.cast(expression.this.copy(), "timestamp")
                minute = exp.cast(exp.func("TRUNC", value.copy(), exp.Literal.string("MI")), "timestamp")
                whole = exp.func("FLOOR", exp.Extract(this=exp.var("SECOND"), expression=value.copy()))
                return self.sql(exp.Add(this=minute, expression=exp.func("NUMTODSINTERVAL", whole, exp.Literal.string("SECOND"))))
            if unit not in self._TRUNC_FORMATS:
                raise ValueError(f"Oracle cannot truncate to {unit}")
            return self.func("TRUNC", expression.this, exp.Literal.string(self._TRUNC_FORMATS[unit]))

        def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
            # text as a DATE is read by the session's date format, which has no time: say which format this text is in
            if expression.to.is_type(exp.DType.DATE) and isinstance(expression.this, exp.Literal) and expression.this.is_string:
                text = expression.this.name
                return self.func("TO_DATE", expression.this, exp.Literal.string("YYYY-MM-DD" if len(text) == 10 else "YYYY-MM-DD HH24:MI:SS"))
            return super().cast_sql(expression, safe_prefix)

        def interval_sql(self, expression: exp.Interval) -> str:
            # the number of an interval has two digits unless it is told how many: SECOND(9), for an interval of years in seconds
            unit = expression.text("unit").upper()
            if unit in ("DAY", "HOUR", "MINUTE", "SECOND") and isinstance(expression.this, exp.Literal):
                return f"INTERVAL {self.sql(expression.this)} {unit}(9)"
            return super().interval_sql(expression)

        def repeat_sql(self, expression: exp.Repeat) -> str:
            # RPAD cycles the pad string to the length asked for
            length = exp.Mul(this=exp.Length(this=expression.this.copy()), expression=expression.args["times"].copy())
            return self.func("RPAD", expression.this, length, expression.this)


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
