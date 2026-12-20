import datetime
import decimal
from typing import Any, Callable, Sequence

from datafinder import Operation, DataFrame, Attribute, to_sql, QueryRunner, sql_for_dialect, column_types
from datafinder.pool import ConnectionPool
from model.relational import Condition
from datafinder.view_ddl import ViewDdl
from model.view import View
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy
from model.relational import Relation

import numpy as np
import pandas as pd
import pyarrow as pa
from sqlglot import exp
from sqlglot.dialects.oracle import Oracle
from sqlglot.generators.oracle import OracleGenerator


_PREDICATES = (exp.Predicate, exp.Escape, exp.Connector, exp.Not)  # what Oracle takes as a condition and does not take as a value


def _unwrapped(node: exp.Expr) -> exp.Expr:
    while isinstance(node, exp.Paren):
        node = node.this
    return node


def _is_condition_slot(node: exp.Expr) -> bool:
    """Whether ``node`` is where SQL wants a condition (WHERE, HAVING, ON, WHEN, AND, OR, NOT) and not a value."""
    while isinstance(node.parent, exp.Paren):
        node = node.parent
    parent = node.parent
    if isinstance(parent, (exp.Where, exp.Having, exp.Connector, exp.Not)):
        return True
    if isinstance(parent, exp.Escape):  # LIKE ... ESCAPE '!': the LIKE stays inside its ESCAPE, and the two together are the condition
        return parent.this is node
    if isinstance(parent, exp.Join):
        return parent.args.get("on") is node
    if isinstance(parent, exp.If):  # WHEN <condition> in a CASE with no operand, or IF(<condition>, ...)
        case = parent.parent
        return parent.this is node and not (isinstance(case, exp.Case) and case.this is not None)
    return False


def _not(condition: exp.Expr) -> exp.Not:
    """``NOT`` of a copy of the condition: an AND or an OR is in brackets, as NOT would only be of its first part (``NOT a AND b``)."""
    copy = condition.copy()
    return exp.Not(this=exp.Paren(this=copy) if isinstance(copy, exp.Connector) else copy)


def _booleans_as_numbers(expression: exp.Expr) -> exp.Expr:
    """Oracle 21c has no BOOLEAN: a boolean is the number 1 or 0, and a condition is only a condition. So TRUE is 1, a condition used as a value (a
    selected comparison, MIN(a > b), the branch of a CASE) is ``CASE WHEN c THEN 1 WHEN NOT c THEN 0 END`` (NULL stays NULL), and a value used
    as a condition (``WHERE flag``, ``WHERE CASE ... THEN 1 ELSE 0 END``) is compared: ``= 1``."""
    for node in reversed(list(expression.walk())):  # the parts of a condition before the condition, which is copied into its CASE
        if isinstance(node, exp.Boolean):
            number = 1 if node.this else 0
            node.replace(exp.EQ(this=exp.Literal.number(1), expression=exp.Literal.number(number)) if _is_condition_slot(node) else exp.Literal.number(number))
        elif isinstance(node, _PREDICATES) and not isinstance(node.parent, exp.Paren) and not _is_condition_slot(node):
            node.replace(exp.Case(ifs=[exp.If(this=node.copy(), true=exp.Literal.number(1)), exp.If(this=_not(node), true=exp.Literal.number(0))]))
        elif isinstance(node, exp.Paren) and isinstance(_unwrapped(node), _PREDICATES) and not _is_condition_slot(node):
            inner = _unwrapped(node)
            node.replace(exp.Case(ifs=[exp.If(this=inner.copy(), true=exp.Literal.number(1)), exp.If(this=_not(inner), true=exp.Literal.number(0))]))
    for node in list(expression.walk()):
        if not isinstance(node, (exp.Where, exp.Having, exp.Connector, exp.Not, exp.If, exp.Join)):
            continue
        slots = [node.args.get("on")] if isinstance(node, exp.Join) else [node.this] if isinstance(node, (exp.Where, exp.Having, exp.Not)) \
            else [node.args["this"], node.args["expression"]] if isinstance(node, exp.Connector) else [node.this]
        for slot in slots:
            if slot is None or not _is_condition_slot(slot) or isinstance(_unwrapped(slot), (*_PREDICATES, exp.Subquery)):
                continue
            slot.replace(exp.EQ(this=slot.copy(), expression=exp.Literal.number(1)))
    return expression


class OracleViewDdl(ViewDdl):
    identify = True
    refresh_kinds = frozenset({"manual", "every"})

    def materialized_schema(self, schema):
        # a materialized view is a table that Oracle fills, in the schema it is made in: its owner needs to be allowed to have both
        return [*self.schema(schema), f"GRANT CREATE TABLE, CREATE MATERIALIZED VIEW TO {self.quote(schema)}"]

    def create_materialized(self, name, select, refresh):
        # Oracle has no CREATE OR REPLACE for a materialized view: it is dropped when it is there (ORA-12003: it is not), and made again with its data
        schedule = ""
        if refresh.period is not None:
            count, unit = refresh.period
            days = {"hour": f"{count}/24", "day": f"{count}", "week": f"{count * 7}"}[unit]
            schedule = f" START WITH SYSDATE NEXT SYSDATE + {days}"
        return [f"""BEGIN EXECUTE IMMEDIATE 'DROP MATERIALIZED VIEW {name}'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -12003 THEN RAISE; END IF; END;""",
                f"CREATE MATERIALIZED VIEW {name} BUILD IMMEDIATE REFRESH COMPLETE{schedule if schedule else ' ON DEMAND'} AS {select}"]

    def schema(self, schema):
        # the schema is a user, made when it is missing (ORA-01920: it is there) and allowed to read the tables of the others
        user = self.quote(schema)
        return [f"""BEGIN EXECUTE IMMEDIATE 'CREATE USER {user} IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1920 THEN RAISE; END IF; END;""",
                f"GRANT SELECT ANY TABLE TO {user}"]


class OracleDialect(Oracle):
    """Oracle as sqlglot writes it, with what Oracle 21c lacks written another way: booleans, LEFT, RIGHT, REPEAT, EXTRACT fields, TRUNC and DATE casts."""

    VIEW_DDL = OracleViewDdl

    class Generator(OracleGenerator):
        def preprocess(self, expression: exp.Expr) -> exp.Expr:
            return _booleans_as_numbers(super().preprocess(expression))

        # Oracle has no LEFT, RIGHT or REPEAT. A result of no characters is NULL in Oracle, as '' is.
        def left_sql(self, expression: exp.Left) -> str:
            return self.func("SUBSTR", expression.this, exp.Literal.number(1), expression.expression)

        def right_sql(self, expression: exp.Right) -> str:
            # the start is clamped to 1, so a count over the length gives the whole string and a count of 0 starts after the end
            start = exp.Greatest(this=exp.Length(this=expression.this.copy()) - expression.expression.copy() + 1, expressions=[exp.Literal.number(1)])
            return self.func("SUBSTR", expression.this, start)

        # EXTRACT in Oracle has no QUARTER, WEEK, ISODOW, DOY or EPOCH: TO_CHAR has them as format elements, and an interval has its parts to add up
        _TO_CHAR_FIELDS = {"QUARTER": "Q", "WEEK": "IW", "DOY": "DDD"}

        def extract_sql(self, expression: exp.Extract) -> str:
            field = expression.name.upper()
            value = expression.expression
            if field == "ISODOW":  # Monday is 1: the days since the Monday of the ISO week (TO_CHAR's D depends on the session's territory)
                day = exp.func("TRUNC", value.copy())  # the date, with no time of day
                return self.sql(exp.Paren(this=exp.Sub(this=day, expression=exp.func("TRUNC", day.copy(), exp.Literal.string("IW"))) + 1))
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
            # Oracle's SECOND of a time has the fraction (59.5): the second of the time is the whole second. The seconds of an interval (a difference) keep theirs
            if field == "MICROSECOND":  # Oracle has no such field: its SECOND is an exact number with the fraction, so the whole microseconds of it
                seconds = exp.Extract(this=exp.var("SECOND"), expression=value.copy())
                seconds.meta["fraction"] = True  # with its fraction, which is what is wanted
                return self.func("TRUNC", exp.Mul(this=seconds, expression=exp.Literal.number(1000000)))
            if field == "SECOND" and not expression.meta.get("fraction") and not isinstance(_unwrapped(value), exp.Sub):
                return self.func("FLOOR", super().extract_sql(expression))
            return super().extract_sql(expression)

        _TRUNC_FORMATS = {"YEAR": "YYYY", "QUARTER": "Q", "MONTH": "MM", "WEEK": "IW", "DAY": "DD", "HOUR": "HH24", "MINUTE": "MI"}

        def timestamptrunc_sql(self, expression: exp.TimestampTrunc) -> str:
            # Oracle's TRUNC takes a format element: a week starts on a Monday (IW), as in Postgres. It has none for seconds, which are the whole seconds added to the minute
            unit = expression.text("unit").upper()
            if unit == "SECOND":
                value = exp.cast(expression.this.copy(), "timestamp")
                minute = exp.cast(exp.func("TRUNC", value.copy(), exp.Literal.string("MI")), "timestamp")
                seconds = exp.Extract(this=exp.var("SECOND"), expression=value.copy())
                seconds.meta["fraction"] = True  # floored here, not twice
                whole = exp.func("FLOOR", seconds)
                return self.sql(exp.Add(this=minute, expression=exp.func("NUMTODSINTERVAL", whole, exp.Literal.string("SECOND"))))
            if unit not in self._TRUNC_FORMATS:
                raise ValueError(f"Oracle cannot truncate to {unit}")
            return self.func("TRUNC", expression.this, exp.Literal.string(self._TRUNC_FORMATS[unit]))

        def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
            # An Oracle DATE has a time of day, which a cast to DATE keeps: truncate it, so a date is a day as in the other databases. Text as a DATE is read
            # by the session's date format, which has no time: say which format this text is in.
            if expression.to.is_type(exp.DType.DATE):
                if isinstance(expression.this, exp.Literal) and expression.this.is_string:
                    fmt = "YYYY-MM-DD" if len(expression.this.name) == 10 else "YYYY-MM-DD HH24:MI:SS"
                    return self.func("TRUNC", exp.func("TO_DATE", expression.this, exp.Literal.string(fmt)))
                return self.func("TRUNC", super().cast_sql(expression, safe_prefix))
            return super().cast_sql(expression, safe_prefix)

        def interval_sql(self, expression: exp.Interval) -> str:
            # the number of an interval has two digits unless it is told how many: SECOND(9), for an interval of years in seconds
            unit = expression.text("unit").upper()
            if unit in ("DAY", "HOUR", "MINUTE", "SECOND") and isinstance(expression.this, exp.Literal):
                return f"INTERVAL {self.sql(expression.this)} {unit}(9)"
            return super().interval_sql(expression)

        # A date plus or minus years or months. Oracle's interval arithmetic is an error when the day does not exist in the month it reaches (31 January
        # plus a month, 29 February plus a year), and ADD_MONTHS moves the last day of a month to the last day of the other month (28 February 2019 plus
        # a year is 29 February 2020), where SQL keeps the day and takes the last day of the month only when the month is short. So the day moves by the
        # number of days between the date and the one that is the same day of the month reached, or the last day of it if that is earlier. Adding that
        # many days keeps the time of day and the type, which is TIMESTAMP when the value is.
        _MONTHS_IN = {"YEAR": 12, "QUARTER": 3, "MONTH": 1}

        def _months_of(self, interval: exp.Expr) -> int | None:
            if not isinstance(interval, exp.Interval) or not isinstance(interval.this, exp.Literal):
                return None
            factor = self._MONTHS_IN.get(interval.text("unit").upper())
            try:
                return None if factor is None else factor * int(interval.this.name)
            except ValueError:
                return None

        def _plus_months(self, value: exp.Expr, months: int) -> str:
            day = exp.func("TRUNC", value.copy())
            number = exp.Literal.number(months)
            same_day = exp.Add(this=exp.func("ADD_MONTHS", exp.func("TRUNC", day.copy(), exp.Literal.string("MM")), number.copy()),
                               expression=exp.Paren(this=exp.Sub(this=exp.Extract(this=exp.var("DAY"), expression=day.copy()), expression=exp.Literal.number(1))))
            reached = exp.func("LEAST", exp.func("ADD_MONTHS", day.copy(), number.copy()), same_day)
            days = exp.func("NUMTODSINTERVAL", exp.Sub(this=reached, expression=day.copy()), exp.Literal.string("DAY"))
            return self.sql(exp.Add(this=value.copy(), expression=days))

        def add_sql(self, expression: exp.Add) -> str:
            months = self._months_of(expression.expression)
            return super().add_sql(expression) if months is None else self._plus_months(expression.this, months)

        def sub_sql(self, expression: exp.Sub) -> str:
            months = self._months_of(expression.expression)
            return super().sub_sql(expression) if months is None else self._plus_months(expression.this, -months)

        def repeat_sql(self, expression: exp.Repeat) -> str:
            # RPAD cycles the pad string to the length asked for
            length = exp.Mul(this=exp.Length(this=expression.this.copy()), expression=expression.args["times"].copy())
            return self.func("RPAD", expression.this, length, expression.this)




def _to_oracle_sql(business_date: datetime.date | None, processing_datetime: datetime.datetime | datetime.date | None,
                   columns: Sequence, table: Relation, op: Condition,
                   order_by: list | None = None, group_by: list | None = None,
                   limit: int | None = None, business_date_to: datetime.date | None = None,
                   distinct: bool = False, offset: int | None = None, having=None,
                   processing_datetime_to: datetime.datetime | datetime.date | None = None) -> str:
    generic_sql = to_sql(business_date, processing_datetime, columns, table, op,
                         order_by, group_by, limit, validate_sqlglot=False,
                         business_date_to=business_date_to, distinct=distinct, offset=offset, having=having,
                         processing_datetime_to=processing_datetime_to)
    return sql_for_dialect(generic_sql, OracleDialect, identify=True)  # Oracle reads an unquoted name as upper case


def _arrow_table(names: list[str], rows: list[tuple], types: Sequence[str] = ()) -> pa.Table:
    """The rows of a query as an Arrow Table, with the types of the values the driver gave (a column with no value is of no type), except a BOOLEAN column,
    which Oracle holds as the number 1 or 0, and a DATE column, which the driver gives as datetimes."""
    def column(i: int) -> pa.Array:
        if i < len(types) and types[i] == "BOOLEAN":
            return pa.array([None if row[i] is None else bool(row[i]) for row in rows], pa.bool_())
        if i < len(types) and types[i] == "DATE" and rows:  # an Oracle DATE has a time, which the driver gives as a datetime
            return pa.array([None if row[i] is None else row[i].date() if isinstance(row[i], datetime.datetime) else row[i] for row in rows], pa.date32())
        if i < len(types) and types[i].startswith("DECIMAL") and rows:  # the driver gives a NUMBER as a float or int
            return pa.array([None if row[i] is None else decimal.Decimal(str(row[i])) for row in rows])
        return pa.array([row[i] for row in rows]) if rows else pa.array([], pa.null())
    return pa.table({name: column(i) for i, name in enumerate(names)})



def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _run_on(connection: Any, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
    """The rows of ``query`` on this connection, which is left open."""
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
    return OracleOutput(_arrow_table(names, rows, types if len(types) == len(names) else ()))


def connect_for(url: str) -> Callable[[], Any]:
    """The function that connects to ``oracle://user:password@host:port/service`` (the port is 1521 when there is none; the user and password are
    percent-decoded). Both the engine and the catalog reader are made from a URL by this."""
    from urllib.parse import unquote, urlparse
    parts = urlparse(url)
    user, password = unquote(parts.username or ""), unquote(parts.password or "")
    dsn = f"{parts.hostname}:{parts.port or 1521}{parts.path}"

    def connect() -> Any:
        import oracledb
        return oracledb.connect(user=user, password=password, dsn=dsn)
    return connect


class OracleEngine(QueryRunner):
    """Runs the queries on one Oracle database, through a pool of connections that opens none until a query runs and closes those nobody has used for
    ``idle_timeout`` seconds. ``connection`` is a URL (``oracle://user:password@host:port/service``) or a function that gives a connection
    (``lambda: oracledb.connect(...)``). A ``MappingRuntime`` holds one for each data store it has a connection for."""

    dialect = OracleDialect

    def __init__(self, connection: Callable[[], Any] | str, max_size: int = 4, idle_timeout: float = 60.0):
        self._url = connection if isinstance(connection, str) else None
        self._connect = connect_for(connection) if isinstance(connection, str) else connection
        self.pool = ConnectionPool(self._connect, max_size, idle_timeout)

    @classmethod
    def from_url(cls, url: str) -> 'OracleEngine':
        return cls(url)

    def sql(self, business_date, processing_datetime, columns, table, op, order_by=None, group_by=None, limit=None, business_date_to=None,
            distinct: bool = False, offset=None, having=None, processing_datetime_to=None) -> str:
        return _to_oracle_sql(business_date, processing_datetime, columns, table, op, order_by, group_by, limit, business_date_to=business_date_to,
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

    def read_view(self, view: View, order_by: list[str] | None = None, timeout_ms: int = 60_000) -> DataFrame:
        query = f"SELECT * FROM {_quoted(view.schema)}.{_quoted(view.name)}"
        if order_by:
            query += " ORDER BY " + ", ".join(_quoted(column) for column in order_by)
        with self.pool.connection() as connection:
            return _run_on(connection, query, timeout_ms)

    def catalog_reader(self):
        """A catalog reader of this database, which makes its own connection for each read, as this engine's pool does."""
        from datafinder_oracle.oracle_reader import OracleCatalogReader
        return OracleCatalogReader(self._connect)

    def close(self) -> None:
        self.pool.close()


class OracleOutput(DataFrame):
    """Wraps the rows of a query that Oracle has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
