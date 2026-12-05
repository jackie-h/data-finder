"""Reads the databases and tables of a Spark session to refresh a mapping from it."""
from __future__ import annotations

from typing import Any

from mapping_markdown.catalog_reader import ColumnRow, SqlCatalogReader


class SparkCatalogReader(SqlCatalogReader):
    """Spark has no primary keys, and keeps the case of a column but not of a table (its names are lower case)."""

    def __init__(self, spark: Any, name: str | None = None):
        """``spark`` is a SparkSession."""
        super().__init__(name or "spark")
        self._spark = spark

    @classmethod
    def from_url(cls, url: str, name: str | None = None, credentials: dict | None = None) -> 'SparkCatalogReader':
        """``spark://`` is a session of its own (``local``), for the tables of its warehouse."""
        from pyspark.sql import SparkSession
        return cls(SparkSession.Builder().getOrCreate(), name)

    def columns(self):
        catalog = self._spark.catalog
        for database in catalog.listDatabases():
            for table in catalog.listTables(database.name):
                if table.isTemporary or table.tableType == "VIEW":
                    continue
                for column in catalog.listColumns(f"{database.name}.{table.name}"):
                    yield ColumnRow(database.name, table.name, column.name, column.dataType, column.nullable)
