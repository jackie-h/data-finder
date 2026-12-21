"""Reads the schemas (users) and tables of an Oracle database to refresh a mapping from it."""
from __future__ import annotations

import re
from typing import Any

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader, normalise_type


class OracleCatalogReader(SqlCatalogReader):
    """A schema is a user, and the users that Oracle maintains itself (SYS, SYSTEM, ...) are left out."""

    def __init__(self, connect: Any, name: str | None = None):
        """``connect`` is a function that gives a connection (``lambda: oracledb.connect(...)``): a connection is made for each read, and closed."""
        super().__init__(name or "oracle")
        self._connect = connect

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None, authentication: Any = None,
                 config_dir: str | None = None) -> 'OracleCatalogReader':
        """``oracle://user:password@host:port/service``, with the ``authentication`` and ``config_dir`` that ``connect_for`` takes."""
        from urllib.parse import urlparse
        from datafinder_oracle.oracle_engine import connect_for
        return cls(connect_for(url, authentication, config_dir), name or urlparse(url).path.lstrip("/"))

    def _query(self, sql: str) -> list[tuple]:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(sql)
            return cursor.fetchall()
        finally:
            connection.close()

    def columns(self):
        for schema, table, column, type_, precision, scale, nullable in self._query("""
                SELECT c.owner, c.table_name, c.column_name, c.data_type, c.data_precision, c.data_scale, c.nullable
                FROM all_tab_columns c
                JOIN all_tables t ON t.owner = c.owner AND t.table_name = c.table_name
                JOIN all_users u ON u.username = c.owner AND u.oracle_maintained = 'N'
                ORDER BY c.owner, c.table_name, c.column_id"""):
            if type_ == "NUMBER" and precision is not None:
                type_ = f"NUMBER({precision},{scale or 0})"
            yield ColumnRow(schema, table, column, type_, nullable == "Y")

    def primary_keys(self):
        return {tuple(row) for row in self._query("""
                SELECT k.owner, k.table_name, k.column_name
                FROM all_constraints c JOIN all_cons_columns k ON k.owner = c.owner AND k.constraint_name = c.constraint_name
                WHERE c.constraint_type = 'P'""")}

    def normalise(self, raw: str) -> str:
        """A ``NUMBER`` is what Oracle has for every number: a whole one is an ``INT`` when it has up to 9 digits and a ``BIGINT`` when it has more, one with a scale is
        a ``DECIMAL``, and one with no precision is a ``DECIMAL``. (A ``BOOLEAN`` is a ``NUMBER(1)`` there, and reads as an ``INT``.)"""
        number = re.fullmatch(r"NUMBER\((\d+),(\d+)\)", raw)
        if number:
            precision, scale = int(number.group(1)), int(number.group(2))
            if scale == 0:
                return "INT" if precision <= 9 else "BIGINT"
            return f"DECIMAL({precision},{scale})"
        return "DECIMAL" if raw == "NUMBER" else normalise_type(raw)
