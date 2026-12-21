"""refresh_mapping — update a mapping markdown from the live schema of a database or catalog, of any backend.

Usage:
    uv run mapping_markdown/src/mapping_markdown/refresh_mapping.py <source> <mapping_path> [--out <path>] [--repo-name <name>]
        [--include <glob> ...] [--exclude <glob> ...] [--existing-only] [--skip-errors] [--credential KEY=VALUE ...]

``source`` is a URL whose scheme says the backend:

    duckdb:///path/to/file.db            postgres://user:password@host:5432/db     oracle://user:password@host:1521/service
    clickhouse://user:password@host:8123/db   spark://                                   iceberg+http://host:8181  (iceberg+https://...)

If --out is omitted the mapping file is updated in place.
"""
from __future__ import annotations

import argparse
import importlib
import sys
from typing import Sequence

from mapping_markdown.catalog_reader import CatalogReader
from mapping_markdown.refresh import refresh_mapping

# scheme -> (module, reader class); the module is imported only for the scheme that is used, so a backend whose driver is not installed does not matter
READERS = {
    "duckdb": ("datafinder_duckdb.duckdb_reader", "DuckDBCatalogReader"),
    "postgres": ("datafinder_postgres.postgres_reader", "PostgresCatalogReader"),
    "postgresql": ("datafinder_postgres.postgres_reader", "PostgresCatalogReader"),
    "oracle": ("datafinder_oracle.oracle_reader", "OracleCatalogReader"),
    "clickhouse": ("datafinder_clickhouse.clickhouse_reader", "ClickHouseCatalogReader"),
    "spark": ("datafinder_spark.spark_reader", "SparkCatalogReader"),
    "iceberg+http": ("datafinder_iceberg.iceberg_catalog_reader", "IcebergCatalogReader"),
    "iceberg+https": ("datafinder_iceberg.iceberg_catalog_reader", "IcebergCatalogReader"),
}


def reader_for(url: str, name: str | None = None, credentials: dict | None = None) -> CatalogReader:
    """The reader of the backend that the scheme of ``url`` names."""
    scheme = url.partition("://")[0].lower()
    if scheme not in READERS or "://" not in url:
        raise ValueError(f"No reader for {url!r}: the source is a URL that starts with one of {', '.join(sorted(READERS))} followed by ://")
    module, class_name = READERS[scheme]
    return getattr(importlib.import_module(module), class_name).from_url(url, name, credentials)


def _credentials(pairs: list[str]) -> dict[str, str]:
    found = {}
    for pair in pairs:
        if "=" not in pair:
            raise ValueError(f"--credential must be KEY=VALUE, got: {pair!r}")
        key, value = pair.split("=", 1)
        found[key] = value
    return found


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Refresh a mapping markdown from the schema of a database or catalog.")
    parser.add_argument("source", help="URL of the database or catalog (duckdb://, postgres://, oracle://, clickhouse://, spark://, iceberg+http://)")
    parser.add_argument("mapping_path", help="Path to the existing mapping markdown file")
    parser.add_argument("--out", dest="output_path", default=None, help="Output path (default: overwrite mapping_path)")
    parser.add_argument("--repo-name", dest="repo_name", default=None, help="Override the repository name (default: derived from the source)")
    parser.add_argument("--include", action="append", default=[], metavar="GLOB", help="Only read schemas that match (repeatable)")
    parser.add_argument("--exclude", action="append", default=[], metavar="GLOB", help="Leave out schemas that match (repeatable)")
    parser.add_argument("--credential", metavar="KEY=VALUE", action="append", default=[], help="Property passed to the backend, for a catalog (repeatable)")
    parser.add_argument("--skip-errors", dest="skip_errors", action="store_true", help="Warn and skip what fails to load instead of aborting")
    parser.add_argument("--existing-only", dest="existing_only", action="store_true",
                        help="Only refresh schemas and tables already in the mapping; ignore new ones")
    args = parser.parse_args(argv)
    try:
        reader = reader_for(args.source, args.repo_name, _credentials(args.credential) or None)
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1

    output_path = args.output_path or args.mapping_path
    print(f"Reading schema from {args.source} …")
    repo = reader.read(args.include or None, args.exclude or None, fail_on_error=not args.skip_errors)
    tables = [t.name for s in repo.schemas for t in s.tables]
    print(f"  Found {len(repo.schemas)} schema(s), {len(tables)} table(s): {', '.join(tables)}")
    print(f"Refreshing {args.mapping_path} …")
    refresh_mapping(args.mapping_path, repo, output_path=output_path, existing_only=args.existing_only)
    print(f"  Written to {output_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
