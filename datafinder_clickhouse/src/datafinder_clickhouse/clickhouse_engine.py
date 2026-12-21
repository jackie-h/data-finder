import datetime
import decimal
import threading
from typing import Any, Sequence
from urllib.parse import parse_qs, unquote, urlparse

from datafinder import DataFrame, QueryRunner
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy

from datafinder_clickhouse.clickhouse_dialect import ClickHouseDialect
import numpy as np
import pandas as pd
import pyarrow as pa


def _quoted(identifier: str) -> str:
    return '`' + identifier.replace('`', '\\`') + '`'


_SERVER_SETTINGS = {"session_timezone": "UTC",  # a timestamp has no zone in the specs
                    "join_use_nulls": 1}  # a LEFT JOIN row with no match is NULL in every column, as in SQL; ClickHouse's default fills a column that is not Nullable with 0 or '' instead


def _is_timeout(error: Exception) -> bool:
    text = str(error)
    return "TIMEOUT_EXCEEDED" in text or "Code: 159" in text or "timed out" in text.lower()


def _as_declared(table: pa.Table, types: Sequence[str]) -> pa.Table:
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


class _Embedded:
    """ClickHouse in the process (chDB, as DuckDB is): the session it was given, which its caller keeps and closes, or one of its own, made when the first query
    runs in the folder ``path`` (none keeps no tables) and closed with the engine. chDB keeps one data path for the whole process."""

    def __init__(self, session: Any, path: str | None):
        self._given = session
        self._path = path
        self._own: Any = None
        self._lock = threading.Lock()

    @property
    def session(self) -> Any:
        with self._lock:
            if self._given is not None:
                return self._given
            if self._own is None:
                from chdb import session
                self._own = session.Session(self._path)
            return self._own

    def query_arrow(self, query: str, timeout_ms: int) -> pa.Table:
        session = self.session
        session.query("SET session_timezone = 'UTC'")
        session.query("SET join_use_nulls = 1")
        session.query(f"SET max_execution_time = {max(timeout_ms / 1000, 0.001)}")
        return session.query(query, "ArrowTable")

    def command(self, statement: str) -> None:
        self.session.query(statement)

    def close(self) -> None:
        with self._lock:
            own, self._own = self._own, None
        if own is not None:
            own.close()


class _Server:
    """A ClickHouse server, which it reaches over HTTP(S) with ``clickhouse-connect``: the client it was given, which its caller keeps and closes, or one of
    its own, made when the first query runs and closed with the engine. The client keeps its own pool of connections, and each query carries its settings, so
    that queries can run at the same time (a client with a session id could not)."""

    def __init__(self, client: Any, arguments: dict[str, Any]):
        self._given = client
        self._arguments = arguments
        self._own: Any = None
        self._lock = threading.Lock()

    @property
    def client(self) -> Any:
        with self._lock:
            if self._given is not None:
                return self._given
            if self._own is None:
                import clickhouse_connect
                self._own = clickhouse_connect.get_client(**self._arguments, settings=_SERVER_SETTINGS, autogenerate_session_id=False)
            return self._own

    def query_arrow(self, query: str, timeout_ms: int) -> pa.Table:
        settings = {**_SERVER_SETTINGS, "max_execution_time": max(timeout_ms / 1000, 0.001)}
        return self.client.query_arrow(query, settings=settings, use_strings=True)

    def command(self, statement: str) -> None:
        if statement.lstrip().upper().startswith("SET "):
            return  # a setting lasts as long as a session, which there is none of: each query has the settings it needs
        self.client.command(statement)

    def close(self) -> None:
        with self._lock:
            own, self._own = self._own, None
        if own is not None:
            own.close()


class ClickHouseEngine(QueryRunner):
    """Runs the queries on ClickHouse, a server or in the process, which the engine knows from how it is made.

    With a ``host`` (or a ``client``, a ``clickhouse_connect`` client that the caller keeps and closes) it is a server, reached over HTTP(S) with the user and
    ``password`` for the ``database``; it connects when the first query runs. Without, it is chDB, ClickHouse in the process as DuckDB is: ``session`` is a
    ``chdb.session.Session`` that the caller keeps and closes, or none, and the engine makes one of its own when the first query runs (``path`` is the folder
    that keeps its tables, none keeps none) and closes it with the engine.

    A URL says which: ``clickhouse://user:password@host:8123/database`` is a server (``?secure=true`` for TLS, the port then 8443 by default, and
    ``verify=false`` not to check its certificate), and a URL with no host is chDB, ``clickhouse://`` with no tables kept and ``clickhouse:///folder`` with them in the
    folder (``clickhouse:///./folder`` for a relative one)."""

    dialect = ClickHouseDialect

    def __init__(self, session: Any = None, path: str | None = None, *, host: str | None = None, port: int | None = None, username: str = "default",
                 password: str = "", database: str = "default", secure: bool = False, verify: bool = True, client: Any = None):
        self._link: _Embedded | _Server
        if host is not None or client is not None:
            self._link = _Server(client, dict(host=host, port=port, username=username, password=password, database=database, secure=secure, verify=verify))
        else:
            self._link = _Embedded(session, path)

    @classmethod
    def from_url(cls, url: str) -> 'ClickHouseEngine':
        parts = urlparse(url)
        if parts.hostname is None:
            path = parts.path
            return cls(path=(path[1:] if path.startswith(("/./", "/../")) else path) or None)
        options = {key: values[-1].lower() for key, values in parse_qs(parts.query).items()}
        secure = options.get("secure", "false") in ("true", "1")
        return cls(host=parts.hostname, port=parts.port, username=unquote(parts.username) if parts.username else "default",
                   password=unquote(parts.password) if parts.password else "", database=parts.path.strip("/") or "default", secure=secure,
                   verify=options.get("verify", "true") not in ("false", "0"))

    @property
    def embedded(self) -> bool:
        """Whether this is chDB, in the process, and not a server."""
        return isinstance(self._link, _Embedded)

    @property
    def session(self) -> Any:
        """The chDB session of an embedded engine."""
        if not isinstance(self._link, _Embedded):
            raise TypeError("A ClickHouse server has no chDB session: it has a client")
        return self._link.session

    @property
    def client(self) -> Any:
        """The ``clickhouse_connect`` client of a server."""
        if not isinstance(self._link, _Server):
            raise TypeError("An embedded ClickHouse has no client: it has a chDB session")
        return self._link.client

    def query_arrow(self, query: str, timeout_ms: int = 60_000) -> pa.Table:
        """The rows of a query, as ClickHouse gives them."""
        try:
            return self._link.query_arrow(query, timeout_ms)
        except Exception as error:
            if _is_timeout(error):
                raise TimeoutError(f"Query exceeded {timeout_ms}ms timeout") from error
            error.add_note(f"SQL: {query}")
            raise

    def run(self, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
        return ClickHouseOutput(_as_declared(self.query_arrow(query, timeout_ms), types))

    def quoted(self, identifier: str) -> str:
        return _quoted(identifier)

    def execute_ddl(self, statements: list[str]) -> None:
        for statement in statements:
            self._link.command(statement)

    def catalog_reader(self):
        """A catalog reader that reads the tables of this engine."""
        from datafinder_clickhouse.clickhouse_reader import ClickHouseCatalogReader
        return ClickHouseCatalogReader(self)

    def close(self) -> None:
        self._link.close()


class ClickHouseOutput(DataFrame):
    """Wraps the rows of a query that ClickHouse has run, as a PyArrow Table: to_pandas() and to_numpy() each convert it independently using
    Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
