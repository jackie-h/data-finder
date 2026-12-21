"""Reads the schemas and tables of a PostgreSQL database to refresh a mapping from it."""
from __future__ import annotations

from typing import Any

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader


class PostgresCatalogReader(SqlCatalogReader):
    system_schemas = frozenset({"pg_catalog", "information_schema", "pg_toast"})

    def __init__(self, connection: Any, name: str | None = None, authentication: Any = None):
        """``connection`` is a psycopg connection that is open, or a connection string (``postgresql://user:password@host/db``), which is connected to as
        ``connect_for`` does with the ``authentication``."""
        super().__init__(name or "postgres")
        self._connection = connection
        self._authentication = authentication

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None, authentication: Any = None) -> 'PostgresCatalogReader':
        return cls(url, name or url.rsplit("/", 1)[-1], authentication)

    def _query(self, sql: str) -> list[tuple]:
        if isinstance(self._connection, str):
            from datafinder_postgres.postgres_engine import connect_for
            with connect_for(self._connection, self._authentication)() as connection, connection.cursor() as cursor:
                cursor.execute(sql.encode())  # (bytes: the query is built, not a literal)
                return cursor.fetchall()
        with self._connection.cursor() as cursor:
            cursor.execute(sql.encode())
            return cursor.fetchall()

    def columns(self):
        for schema, table, column, type_, nullable in self._query("""
                SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull
                FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p')
                ORDER BY n.nspname, c.relname, a.attnum"""):
            yield ColumnRow(schema, table, column, type_, nullable)

    def primary_keys(self):
        return {tuple(row) for row in self._query("""
                SELECT n.nspname, c.relname, a.attname
                FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
                WHERE i.indisprimary""")}
