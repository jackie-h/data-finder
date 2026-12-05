"""Reads the databases and tables of ClickHouse (chDB, in the process) to refresh a mapping from it."""
from __future__ import annotations

from typing import Any

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader


class ClickHouseCatalogReader(SqlCatalogReader):
    """A schema is a database. A column can be missing when its type is ``Nullable``; the primary key is the ``ORDER BY`` of a MergeTree table (a Memory table has none)."""
    system_schemas = frozenset({"system", "INFORMATION_SCHEMA", "information_schema"})

    def __init__(self, session: Any = None, name: str | None = None):
        """``session`` is a chDB session; without one, the session that ``ClickHouseConnect`` runs its queries in."""
        super().__init__(name or "clickhouse")
        self._session = session

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None) -> 'ClickHouseCatalogReader':
        """``clickhouse://path`` reads the chDB files in that folder."""
        from chdb import session
        return cls(session.Session(url.removeprefix("clickhouse://") or None), name)

    def _query(self, sql: str) -> list[tuple]:
        session = self._session
        if session is None:
            from datafinder_clickhouse.clickhouse_engine import _session
            session = _session()
        table = session.query(sql, "ArrowTable")
        return list(zip(*[column.to_pylist() for column in table.columns])) if table.num_rows else []

    def columns(self):
        for schema, table, column, type_ in self._query("""
                SELECT c.database, c.table, c.name, c.type FROM system.columns c
                JOIN system.tables t ON t.database = c.database AND t.name = c.table AND t.engine NOT LIKE '%View'
                ORDER BY c.database, c.table, c.position"""):
            yield ColumnRow(schema, table, column, type_, type_.startswith("Nullable("))

    def primary_keys(self):
        return {tuple(row) for row in self._query("SELECT database, table, name FROM system.columns WHERE is_in_primary_key")}
