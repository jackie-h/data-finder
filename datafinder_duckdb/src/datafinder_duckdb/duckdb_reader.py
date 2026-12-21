"""Reads the schemas and tables of a DuckDB database (a file, or a connection that is open) to refresh a mapping from it."""
from __future__ import annotations

import duckdb

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader


class DuckDBCatalogReader(SqlCatalogReader):
    system_schemas = frozenset({"information_schema", "pg_catalog"})

    def __init__(self, database: str | duckdb.DuckDBPyConnection, name: str | None = None):
        """``database`` is the path of the file, which is opened read only for each read, or a connection."""
        is_path = isinstance(database, str)
        super().__init__(name or (database if is_path else "duckdb"), f"duckdb://{database}" if is_path else None)
        self._database = database

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None) -> 'DuckDBCatalogReader':
        """``duckdb:///path/to/file.db`` (or ``duckdb://path`` as a relative path)."""
        return cls(url.removeprefix("duckdb://"), name)

    def _query(self, sql: str) -> list[tuple]:
        if not isinstance(self._database, str):
            return self._database.execute(sql).fetchall()
        connection = duckdb.connect(self._database, read_only=True)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()

    def columns(self):
        for schema, table, column, type_, nullable in self._query("""
                SELECT c.table_schema, c.table_name, c.column_name, c.data_type, c.is_nullable
                FROM information_schema.columns c
                JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name AND t.table_type = 'BASE TABLE'
                ORDER BY c.table_schema, c.table_name, c.ordinal_position"""):
            yield ColumnRow(schema, table, column, type_, nullable == "YES")

    def primary_keys(self):
        return {(schema, table, column)
                for schema, table, columns in self._query(
                    "SELECT schema_name, table_name, constraint_column_names FROM duckdb_constraints() WHERE constraint_type = 'PRIMARY KEY'")
                for column in columns}
