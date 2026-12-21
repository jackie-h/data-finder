"""Reads the databases and tables of ClickHouse (a server, or chDB in the process) to refresh a mapping from it."""
from __future__ import annotations

from typing import TYPE_CHECKING

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader

if TYPE_CHECKING:
    from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine


class ClickHouseCatalogReader(SqlCatalogReader):
    """A schema is a database. A column can be missing when its type is ``Nullable``; the primary key is the ``ORDER BY`` of a MergeTree table (a Memory table has none)."""
    system_schemas = frozenset({"system", "INFORMATION_SCHEMA", "information_schema"})

    def __init__(self, engine: 'ClickHouseEngine', name: str | None = None):
        """``engine`` is the ClickHouse engine that runs the queries that read the catalog: a server, or chDB (which keeps one data path for the whole process)."""
        super().__init__(name or "clickhouse")
        self._engine = engine

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None) -> 'ClickHouseCatalogReader':
        """``clickhouse://user:password@host:8123/database`` reads a server, and ``clickhouse:///folder`` the chDB files in that folder (see ``ClickHouseEngine``)."""
        from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
        return cls(ClickHouseEngine.from_url(url), name)

    def _query(self, sql: str) -> list[tuple]:
        table = self._engine.query_arrow(sql)
        return list(zip(*[column.to_pylist() for column in table.columns])) if table.num_rows else []

    def columns(self):
        for schema, table, column, type_ in self._query("""
                SELECT c.database, c.table, c.name, c.type FROM system.columns c
                JOIN system.tables t ON t.database = c.database AND t.name = c.table AND t.engine NOT LIKE '%View'
                ORDER BY c.database, c.table, c.position"""):
            yield ColumnRow(schema, table, column, type_, type_.startswith("Nullable("))

    def primary_keys(self):
        return {tuple(row) for row in self._query("SELECT database, table, name FROM system.columns WHERE is_in_primary_key")}
