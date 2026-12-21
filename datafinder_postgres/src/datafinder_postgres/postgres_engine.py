from typing import Any, Callable, Sequence

from datafinder import DataFrame, QueryRunner
from datafinder.authentication import Authentication, AwsIamAuthentication, BasicAuthentication, KerberosAuthentication, authentication_of
from datafinder.pool import ConnectionPool
from datafinder_postgres.postgres_dialect import PgVector
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy

import numpy as np
import pandas as pd
import pyarrow as pa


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


def _iam_connect(url: str, kind: AwsIamAuthentication) -> Callable[[], Any]:
    from urllib.parse import parse_qs, unquote, urlparse
    parts = urlparse(url)
    if not parts.username or not parts.hostname:
        raise ValueError("AWS IAM authentication needs the user and the host in the URL: postgresql://user@host/db")
    host, port, user = parts.hostname, parts.port or 5432, unquote(parts.username)
    options: dict[str, Any] = {} if "sslmode" in parse_qs(parts.query) else {"sslmode": "require"}

    def connect() -> Any:
        try:
            import boto3
        except ImportError as error:
            raise ImportError("AWS IAM authentication needs boto3: install data-finder[aws_iam]") from error
        import psycopg
        token = boto3.client("rds", region_name=kind.region).generate_db_auth_token(DBHostname=host, Port=port, DBUsername=user, Region=kind.region)
        return psycopg.connect(url, password=token, **options)  # a token is short-lived, so each connection has its own
    return connect


def connect_for(url: str, authentication: Authentication | str | None = None) -> Callable[[], Any]:
    """The function that connects to ``postgresql://user:password@host:port/db``. Both the engine and the catalog reader are made from a URL by this.

    ``authentication`` is a ``BasicAuthentication`` (its user and password take the place of the URL's), or ``"kerberos"`` or ``KerberosAuthentication()``:
    the connection then uses GSSAPI with the Kerberos ticket of the process (from ``kinit``) and no password, and is refused if the server asks for another
    way (``require_auth=gss``, which needs libpq 16 or later). The server's ``pg_hba.conf`` must have a ``gss`` line for it. The service name is ``postgres``
    unless the URL says otherwise (``?krbsrvname=...``).

    ``AwsIamAuthentication`` (or ``"aws_iam"``) is IAM database authentication on RDS and Aurora: each new connection asks AWS (``boto3``) for a token, which
    lasts 15 minutes and is sent as the password, for the user of the URL, and the connection uses TLS (``sslmode=require`` unless the URL has its own)."""
    kind = authentication_of(authentication)
    options: dict[str, Any] = {}
    if isinstance(kind, BasicAuthentication):
        options = {"user": kind.user, "password": kind.password}
    elif isinstance(kind, KerberosAuthentication):
        options = {"require_auth": "gss"}
    elif isinstance(kind, AwsIamAuthentication):
        return _iam_connect(url, kind)
    elif kind is not None:
        raise TypeError(f"PostgreSQL does not use {kind!r} authentication: it takes BasicAuthentication or KerberosAuthentication")

    def connect() -> Any:
        import psycopg
        return psycopg.connect(url, **options)
    return connect


class PostgresEngine(QueryRunner):
    """Runs the queries on one PostgreSQL database, through a pool of connections that opens none until a query runs and closes those nobody has used for
    ``idle_timeout`` seconds. ``connection`` is a URL (``postgresql://user:password@host/db``) or a function that gives a connection
    (``lambda: psycopg.connect(...)``). A ``MappingRuntime`` holds one for each data store it has a connection for."""

    dialect = PgVector
    identify_names = True  # PostgreSQL reads an unquoted name as lower case

    def __init__(self, connection: Callable[[], Any] | str, max_size: int = 4, idle_timeout: float = 60.0,
                 authentication: Authentication | str | None = None):
        """``authentication`` is for a URL, as ``connect_for`` takes it; a function that gives a connection has its own."""
        if not isinstance(connection, str) and authentication is not None:
            raise ValueError("authentication is for a URL: a function that gives a connection does its own")
        connect = connect_for(connection, authentication) if isinstance(connection, str) else connection
        self._url = connection if isinstance(connection, str) else None
        self._authentication = authentication
        self.pool = ConnectionPool(connect, max_size, idle_timeout)

    @classmethod
    def from_url(cls, url: str, authentication: Authentication | str | None = None) -> 'PostgresEngine':
        return cls(url, authentication=authentication)

    def run(self, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
        with self.pool.connection() as connection:
            return _run_on(connection, query, timeout_ms, types)

    def quoted(self, identifier: str) -> str:
        return _quoted(identifier)

    def execute_ddl(self, statements: list[str]) -> None:
        with self.pool.connection() as connection:
            with connection.cursor() as cursor:
                for statement in statements:
                    cursor.execute(statement)
            connection.commit()

    def catalog_reader(self):
        """A catalog reader of this database (it opens its own connection from the URL, or uses the pool's function)."""
        from datafinder_postgres.postgres_reader import PostgresCatalogReader
        if self._url is None:
            raise NotImplementedError("A catalog reader is made from a URL: this engine was given a function that connects")
        return PostgresCatalogReader(self._url, authentication=self._authentication)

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
