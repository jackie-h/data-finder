"""The command that refreshes a mapping from the schema of any backend: its source is a URL, whose scheme picks the reader. DuckDB runs it here; the readers of the
others are tested on their own tables (``catalog_reader_checks``)."""
import duckdb
import pytest

from mapping_markdown.refresh_mapping import READERS, main, reader_for

_MAPPING = """# Mapping

## Model: model.md

## DataStore: db (Database)

### Schema: trading

#### Table: trades → Trade

| Column | Type | Key | Nullable | Property |
|--------|------|-----|----------|----------|
| sym    | VARCHAR |  | Y | symbol |
| gone   | INT  |     | Y | old |
"""


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "book.db"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA trading")
    connection.execute("CREATE TABLE trading.trades (sym VARCHAR, price DOUBLE)")
    connection.execute("CREATE SCHEMA other")
    connection.execute("CREATE TABLE other.extra (id INT)")
    connection.close()
    return path


def test_refreshes_a_mapping_in_place(database, tmp_path, capsys):
    mapping = tmp_path / "mapping.md"
    mapping.write_text(_MAPPING, encoding="utf-8")
    assert main([f"duckdb://{database}", str(mapping), "--existing-only"]) == 0
    text = mapping.read_text(encoding="utf-8")
    assert "price" in text and "DOUBLE" in text  # a new column
    assert "gone" not in text  # a column the table has no more
    assert "symbol" in text  # the property of a column that is still there
    assert "extra" not in text  # a table that the mapping did not have
    assert "Found 2 schema(s), 2 table(s)" in capsys.readouterr().out


def test_include_leaves_out_the_other_schemas(database, tmp_path):
    mapping = tmp_path / "mapping.md"
    mapping.write_text(_MAPPING, encoding="utf-8")
    out = tmp_path / "out.md"
    assert main([f"duckdb://{database}", str(mapping), "--out", str(out), "--include", "tra*"]) == 0
    assert "extra" not in out.read_text(encoding="utf-8")
    assert mapping.read_text(encoding="utf-8") == _MAPPING  # --out leaves the mapping as it was


def test_new_tables_are_added_unless_existing_only(database, tmp_path):
    mapping = tmp_path / "mapping.md"
    mapping.write_text(_MAPPING, encoding="utf-8")
    main([f"duckdb://{database}", str(mapping)])
    assert "extra" in mapping.read_text(encoding="utf-8")


@pytest.mark.parametrize("source", ["book.db", "mysql://host/db", ""])
def test_a_source_with_no_reader_is_an_error(source, tmp_path, capsys):
    mapping = tmp_path / "mapping.md"
    mapping.write_text(_MAPPING, encoding="utf-8")
    assert main([source, str(mapping)]) == 1
    assert "No reader" in capsys.readouterr().err


def test_a_credential_must_be_a_key_and_a_value(tmp_path, capsys):
    assert main(["iceberg+http://localhost:8181", "m.md", "--credential", "token"]) == 1
    assert "KEY=VALUE" in capsys.readouterr().err


@pytest.mark.parametrize("scheme", sorted(READERS))
def test_every_scheme_names_a_reader_class(scheme):
    import importlib
    module, class_name = READERS[scheme]
    assert hasattr(getattr(importlib.import_module(module), class_name), "from_url")


def test_the_scheme_picks_the_reader(database):
    assert type(reader_for(f"duckdb://{database}")).__name__ == "DuckDBCatalogReader"
