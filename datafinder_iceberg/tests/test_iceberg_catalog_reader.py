"""Tests of iceberg_catalog_reader.py: reading a catalog, its schemas and the SQL of a table."""
import os
import shutil
import sys
import tempfile

import pytest

import logging
from datafinder_examples_tests.catalog_runner import register
from datafinder_generator.generator import generate
from datafinder_iceberg.iceberg_catalog_reader import (
    IcebergCatalogReader,
    load_schema_from_catalog,
    load_schema_from_dict,
    read_repository_from_catalog,
    read_repository_from_iceberg_catalog,
    schema_to_table,
)
from iceberg_harness import create_tables, iceberg_type
from mapping_markdown.markdown_mapping import load
from model.relational import Table
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.schema import Schema, Schema as IcebergSchema
from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
)
from unittest.mock import MagicMock, patch


# --- from test_iceberg_catalog_reader.py

def _make_catalog_mock(namespaces, tables_by_namespace, schemas_by_table, name="test_catalog"):
    catalog = MagicMock()
    catalog.name = name
    catalog.list_namespaces.return_value = namespaces
    catalog.list_tables.side_effect = lambda ns: tables_by_namespace.get(tuple(ns), [])
    def _load_table(table_id):
        mock_table = MagicMock()
        mock_table.schema.return_value = schemas_by_table[table_id]
        return mock_table
    catalog.load_table.side_effect = _load_table
    return catalog


def _make_schema(*fields, identifier_field_ids=()):
    id_set = set(identifier_field_ids)
    return Schema(
        *[NestedField(i + 1, name, typ, required=(i + 1) in id_set)
          for i, (name, typ) in enumerate(fields)],
        identifier_field_ids=identifier_field_ids,
    )


@patch("datafinder_iceberg.iceberg_catalog_reader.RestCatalog")
class TestIcebergReader:

    def test_repository_name(self, MockCatalog):
        MockCatalog.return_value = _make_catalog_mock([], {}, {}, name="my_catalog")
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "my_catalog")
        assert repo.name == "my_catalog"

    def test_schemas_and_tables_loaded(self, MockCatalog):
        schema = _make_schema(("id", IntegerType()), ("name", StringType()))
        MockCatalog.return_value = _make_catalog_mock(
            namespaces=[("finance",)],
            tables_by_namespace={("finance",): [("finance", "accounts")]},
            schemas_by_table={("finance", "accounts"): schema},
        )
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")
        assert len(repo.schemas) == 1
        assert repo.schemas[0].name == "finance"
        assert len(repo.schemas[0].tables) == 1
        assert repo.schemas[0].tables[0].name == "accounts"

    def test_columns_mapped(self, MockCatalog):
        schema = _make_schema(("id", IntegerType()), ("name", StringType()))
        MockCatalog.return_value = _make_catalog_mock(
            namespaces=[("finance",)],
            tables_by_namespace={("finance",): [("finance", "accounts")]},
            schemas_by_table={("finance", "accounts"): schema},
        )
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")
        cols = {c.name: c.type for c in repo.schemas[0].tables[0].columns}
        assert cols == {"id": "INT", "name": "VARCHAR"}

    def test_identifier_fields_marked_as_primary_key(self, MockCatalog):
        # field_id=1 for "id", field_id=2 for "name"; mark field 1 as identifier
        schema = _make_schema(("id", IntegerType()), ("name", StringType()),
                              identifier_field_ids=(1,))
        MockCatalog.return_value = _make_catalog_mock(
            namespaces=[("finance",)],
            tables_by_namespace={("finance",): [("finance", "accounts")]},
            schemas_by_table={("finance", "accounts"): schema},
        )
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")
        cols = {c.name: c.primary_key for c in repo.schemas[0].tables[0].columns}
        assert cols == {"id": True, "name": False}

    def test_no_identifier_fields_all_false(self, MockCatalog):
        schema = _make_schema(("id", IntegerType()), ("name", StringType()))
        MockCatalog.return_value = _make_catalog_mock(
            namespaces=[("finance",)],
            tables_by_namespace={("finance",): [("finance", "accounts")]},
            schemas_by_table={("finance", "accounts"): schema},
        )
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")
        assert all(not c.primary_key for c in repo.schemas[0].tables[0].columns)

    def test_composite_primary_key(self, MockCatalog):
        schema = _make_schema(
            ("fund_id", IntegerType()), ("account_id", IntegerType()), ("name", StringType()),
            identifier_field_ids=(1, 2),
        )
        MockCatalog.return_value = _make_catalog_mock(
            namespaces=[("finance",)],
            tables_by_namespace={("finance",): [("finance", "accounts")]},
            schemas_by_table={("finance", "accounts"): schema},
        )
        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")
        cols = {c.name: c.primary_key for c in repo.schemas[0].tables[0].columns}
        assert cols == {"fund_id": True, "account_id": True, "name": False}

    def test_fail_on_error_true_raises(self, MockCatalog):
        catalog = MagicMock()
        catalog.list_namespaces.return_value = [("finance",)]
        catalog.list_tables.return_value = [("finance", "not_iceberg")]
        catalog.load_table.side_effect = Exception("Not an Iceberg table")
        MockCatalog.return_value = catalog

        with pytest.raises(Exception, match="Not an Iceberg table"):
            read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog", fail_on_error=True)

    def test_fail_on_error_false_skips_table(self, MockCatalog):
        catalog = MagicMock()
        catalog.list_namespaces.return_value = [("finance",)]
        catalog.list_tables.return_value = [("finance", "not_iceberg")]
        catalog.load_table.side_effect = Exception("Not an Iceberg table")
        MockCatalog.return_value = catalog

        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog", fail_on_error=False)
        assert repo.schemas[0].tables == []

    def test_fail_on_error_false_logs_warning(self, MockCatalog, caplog):
        catalog = MagicMock()
        catalog.list_namespaces.return_value = [("finance",)]
        catalog.list_tables.return_value = [("finance", "not_iceberg")]
        catalog.load_table.side_effect = Exception("Not an Iceberg table")
        MockCatalog.return_value = catalog

        with caplog.at_level(logging.WARNING, logger="datafinder_iceberg.iceberg_catalog_reader"):
            read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog", fail_on_error=False)

        assert "not_iceberg" in caplog.text
        assert "Not an Iceberg table" in caplog.text

    def test_fail_on_error_defaults_to_true(self, MockCatalog):
        catalog = MagicMock()
        catalog.list_namespaces.return_value = [("finance",)]
        catalog.list_tables.return_value = [("finance", "not_iceberg")]
        catalog.load_table.side_effect = Exception("Not an Iceberg table")
        MockCatalog.return_value = catalog

        with pytest.raises(Exception):
            read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog")

    def test_skips_bad_table_but_loads_good_ones(self, MockCatalog):
        good_schema = _make_schema(("id", IntegerType()))
        catalog = MagicMock()
        catalog.list_namespaces.return_value = [("finance",)]
        catalog.list_tables.return_value = [
            ("finance", "not_iceberg"),
            ("finance", "accounts"),
        ]
        def _load(table_id):
            if table_id[-1] == "not_iceberg":
                raise Exception("Not an Iceberg table")
            mock = MagicMock()
            mock.schema.return_value = good_schema
            return mock
        catalog.load_table.side_effect = _load
        MockCatalog.return_value = catalog

        repo = read_repository_from_iceberg_catalog("https://catalog.example.com", "test_catalog", fail_on_error=False)
        table_names = [t.name for t in repo.schemas[0].tables]
        assert table_names == ["accounts"]


class TestLoadSchemaFromDict:

    def test_builds_table_from_schema_dict(self):
        schema_dict = {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "type": "int", "required": True},
                {"id": 2, "name": "name", "type": "string", "required": False},
            ],
        }
        table = load_schema_from_dict(schema_dict, "accounts")
        assert table.name == "accounts"
        col_names = [c.name for c in table.columns]
        assert col_names == ["id", "name"]


# --- from test_iceberg_catalog_reader_memory.py

@pytest.fixture
def catalog():
    cat = InMemoryCatalog("test", **{})
    cat.create_namespace("ref_data")
    cat.create_namespace("trading")

    cat.create_table(
        "ref_data.account_master",
        schema=Schema(
            NestedField(1, "ID", IntegerType()),
            NestedField(2, "ACCT_NAME", StringType()),
        ),
    )
    cat.create_table(
        "trading.trades",
        schema=Schema(
            NestedField(1, "sym", StringType()),
            NestedField(2, "price", DoubleType()),
            NestedField(3, "is_settled", BooleanType()),
            NestedField(4, "in_z", TimestampType()),
        ),
    )
    return cat


class TestIcebergCatalogReaderMemory:

    def test_schemas_loaded(self, catalog):
        repo = read_repository_from_catalog(catalog)
        schema_names = {s.name for s in repo.schemas}
        assert schema_names == {"ref_data", "trading"}

    def test_tables_loaded(self, catalog):
        repo = read_repository_from_catalog(catalog)
        by_schema = {s.name: s for s in repo.schemas}
        assert [t.name for t in by_schema["ref_data"].tables] == ["account_master"]
        assert [t.name for t in by_schema["trading"].tables] == ["trades"]

    def test_column_types_mapped(self, catalog):
        repo = read_repository_from_catalog(catalog)
        by_schema = {s.name: s for s in repo.schemas}
        cols = {c.name: c.type for c in by_schema["ref_data"].tables[0].columns}
        assert cols == {"ID": "INT", "ACCT_NAME": "VARCHAR"}

    def test_double_and_boolean_columns(self, catalog):
        repo = read_repository_from_catalog(catalog)
        by_schema = {s.name: s for s in repo.schemas}
        cols = {c.name: c.type for c in by_schema["trading"].tables[0].columns}
        assert cols["price"] == "DOUBLE"
        assert cols["is_settled"] == "BOOLEAN"
        assert cols["in_z"] == "TIMESTAMP"

    def test_name_is_catalog_name(self, catalog):
        repo = read_repository_from_catalog(catalog)
        assert repo.name == "test"


@pytest.fixture
def multi_schema_catalog():
    cat = InMemoryCatalog("test", **{})
    _simple_schema = Schema(NestedField(1, "id", IntegerType()))
    for ns in ("finance_trusted", "finance_raw", "hr_trusted", "hr_raw", "audit"):
        cat.create_namespace(ns)
        cat.create_table(f"{ns}.records", schema=_simple_schema)
    return cat


class TestSchemaFiltering:

    def test_no_filter_loads_all(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog)
        assert {s.name for s in repo.schemas} == {
            "finance_trusted", "finance_raw", "hr_trusted", "hr_raw", "audit"
        }

    def test_include_pattern(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog, include_schemas=["*_trusted"])
        assert {s.name for s in repo.schemas} == {"finance_trusted", "hr_trusted"}

    def test_exclude_pattern(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog, exclude_schemas=["*_raw"])
        assert {s.name for s in repo.schemas} == {"finance_trusted", "hr_trusted", "audit"}

    def test_include_and_exclude(self, multi_schema_catalog):
        repo = read_repository_from_catalog(
            multi_schema_catalog,
            include_schemas=["finance_*"],
            exclude_schemas=["*_raw"],
        )
        assert {s.name for s in repo.schemas} == {"finance_trusted"}

    def test_include_exact_name(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog, include_schemas=["audit"])
        assert {s.name for s in repo.schemas} == {"audit"}

    def test_exclude_all_matches_empty(self, multi_schema_catalog):
        repo = read_repository_from_catalog(
            multi_schema_catalog, exclude_schemas=["finance_*", "hr_*", "audit"]
        )
        assert repo.schemas == []

    def test_include_no_match_empty(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog, include_schemas=["nonexistent_*"])
        assert repo.schemas == []

    def test_multiple_include_patterns(self, multi_schema_catalog):
        repo = read_repository_from_catalog(
            multi_schema_catalog, include_schemas=["finance_trusted", "hr_trusted"]
        )
        assert {s.name for s in repo.schemas} == {"finance_trusted", "hr_trusted"}

    def test_tables_still_loaded_after_filter(self, multi_schema_catalog):
        repo = read_repository_from_catalog(multi_schema_catalog, include_schemas=["*_trusted"])
        for schema in repo.schemas:
            assert len(schema.tables) == 1
            assert schema.tables[0].name == "records"


# --- from test_iceberg_catalog_reader_shared.py
# The catalog reader of Iceberg on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. Its tables are made from the columns of
# each suite's ``schema.sql`` (``iceberg_harness``); what an Iceberg type must be for a type of the suites is written here by hand.

ICEBERG_TYPES = {
    "INT": "int", "BIGINT": "long", "DOUBLE": "double", "DATE": "date", "TIMESTAMP": "timestamp", "VARCHAR": "string", "BOOLEAN": "boolean",
    "DECIMAL(18,2)": "decimal(18, 2)", "DECIMAL(10,4)": "decimal(10, 4)", "VECTOR(3)": "list<float>",
}


@pytest.mark.parametrize("suite_type,iceberg", ICEBERG_TYPES.items())
def test_a_type_of_the_suites_is_the_iceberg_type_of_the_table_spec(suite_type, iceberg):
    assert str(iceberg_type(suite_type)) == iceberg


def _load(_, suite):
    catalog = InMemoryCatalog("test")
    create_tables(catalog, suite)
    return IcebergCatalogReader(catalog)


register(globals(), "iceberg", _load)


# --- from test_iceberg_catalog_sql.py

_MAPPING_FILE = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "finance_mapping.md")
)


_CATALOG_MAPPING_FILE = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "finance_catalog_mapping.md")
)


_FINDER_MODULES = [
    "finance", "finance.reference_data", "finance.trade",
    "finance.reference_data.account_finder",
    "finance.reference_data.account_finder_base",
    "finance.reference_data.branch_finder",
    "finance.reference_data.branch_finder_base",
    "finance.reference_data.instrument_finder",
    "finance.reference_data.instrument_finder_base",
    "finance.trade.trade_finder",
    "finance.trade.trade_finder_base",
]


def _build_iceberg_catalog(catalog_name: str) -> InMemoryCatalog:
    cat = InMemoryCatalog(catalog_name, **{})
    cat.create_namespace("ref_data")
    cat.create_namespace("trading")
    cat.create_table("ref_data.account_master", schema=IcebergSchema(
        NestedField(1, "ID", IntegerType()),
        NestedField(2, "ACCT_NAME", StringType()),
        NestedField(3, "BRANCH_ID", IntegerType()),
        NestedField(4, "in_z", TimestampType()),
        NestedField(5, "out_z", TimestampType()),
    ))
    cat.create_table("ref_data.branch", schema=IcebergSchema(
        NestedField(1, "ID", IntegerType()),
        NestedField(2, "CITY", StringType()),
    ))
    cat.create_table("ref_data.price", schema=IcebergSchema(
        NestedField(1, "SYM", StringType()),
        NestedField(2, "PRICE", DoubleType()),
        NestedField(3, "in_z", TimestampType()),
        NestedField(4, "out_z", TimestampType()),
    ))
    cat.create_table("trading.trades", schema=IcebergSchema(
        NestedField(1, "sym", StringType()),
        NestedField(2, "price", DoubleType()),
        NestedField(3, "is_settled", BooleanType()),
        NestedField(4, "account_id", IntegerType()),
        NestedField(5, "in_z", TimestampType()),
        NestedField(6, "out_z", TimestampType()),
    ))
    cat.create_table("trading.contractualposition", schema=IcebergSchema(
        NestedField(1, "DATE", DateType()),
        NestedField(2, "QUANTITY", DoubleType()),
        NestedField(3, "NPV", DoubleType()),
        NestedField(4, "in_z", TimestampType()),
        NestedField(5, "out_z", TimestampType()),
    ))
    cat.create_table("trading.financialmeasure", schema=IcebergSchema(
        NestedField(1, "DATE", DateType()),
        NestedField(2, "ACCOUNT_ID", IntegerType()),
        NestedField(3, "MEASURE_TYPE", StringType()),
        NestedField(4, "MEASURE_VALUE", DecimalType(18, 2)),
        NestedField(5, "in_z", TimestampType()),
        NestedField(6, "out_z", TimestampType()),
    ))
    return cat


class TestDataCatalogQualifiedName:
    """Unit tests: DataCatalog carries catalog name into qualified_name."""

    def test_datastore_is_datacatalog(self):
        cat = _build_iceberg_catalog("my_catalog")
        repo = read_repository_from_catalog(cat)
        from model.relational import DataCatalog
        assert isinstance(repo, DataCatalog)

    def test_catalog_name_set(self):
        cat = _build_iceberg_catalog("my_catalog")
        repo = read_repository_from_catalog(cat)
        assert repo.name == "my_catalog"

    def test_schema_datastore_is_datacatalog(self):
        cat = _build_iceberg_catalog("my_catalog")
        repo = read_repository_from_catalog(cat)
        from model.relational import DataCatalog
        by_schema = {s.name: s for s in repo.schemas}
        assert isinstance(by_schema["ref_data"].datastore, DataCatalog)

    def test_table_qualified_name_includes_catalog(self):
        cat = _build_iceberg_catalog("my_catalog")
        repo = read_repository_from_catalog(cat)
        by_schema = {s.name: s for s in repo.schemas}
        table = next(t for t in by_schema["ref_data"].tables if t.name == "account_master")
        assert table.qualified_name == "my_catalog.ref_data.account_master"


@pytest.fixture(scope="module")
def finders():
    """Load mapping.md via _build_repository_from_content, then compare against catalog."""
    cat = _build_iceberg_catalog("my_catalog")
    catalog_repo = read_repository_from_catalog(cat)

    temp_dir = tempfile.mkdtemp()
    for mod in _FINDER_MODULES:
        sys.modules.pop(mod, None)
    sys.path.insert(0, temp_dir)

    # load() without a repo argument uses _build_repository_from_content to parse the
    # markdown structure, then we pass the catalog repo so its DataCatalog tables
    # (with qualified_name = catalog.schema.table) replace the plain markdown-built ones.
    mapping = load(_MAPPING_FILE, catalog_repo)
    generate(mapping, temp_dir)

    from finance.reference_data.account_finder import AccountFinder  # pyright: ignore[reportMissingImports]
    from finance.reference_data.instrument_finder import InstrumentFinder  # pyright: ignore[reportMissingImports]
    from finance.trade.trade_finder import TradeFinder  # pyright: ignore[reportMissingImports]

    yield {"Account": AccountFinder(), "Instrument": InstrumentFinder(), "Trade": TradeFinder()}

    sys.path.remove(temp_dir)
    for mod in _FINDER_MODULES:
        sys.modules.pop(mod, None)
    shutil.rmtree(temp_dir, ignore_errors=True)


class TestIcebergCatalogPrefixInSQL:
    """E2E: catalog prefix flows from DataCatalog through mapping into generated SQL."""

    def test_account_sql_contains_catalog_prefix(self, finders):
        account = finders["Account"]
        sql = account.find_all(
            None, None, [account.id_(), account.name()],
        ).to_sql()
        assert "my_catalog.ref_data.account_master" in sql

    def test_instrument_sql_contains_catalog_prefix(self, finders):
        instrument = finders["Instrument"]
        sql = instrument.find_all(
            None, "2024-01-01 00:00:00", [instrument.symbol(), instrument.price()],
        ).to_sql()
        assert "my_catalog.ref_data.price" in sql

    def test_trade_sql_contains_catalog_prefix(self, finders):
        trade = finders["Trade"]
        sql = trade.find_all(
            None, "2024-01-01 00:00:00", [trade.symbol(), trade.price()],
        ).to_sql()
        assert "my_catalog.trading.trades" in sql


_CATALOG_MAPPING_MODULES = [
    "finance", "finance.reference_data", "finance.trade",
    "finance.reference_data.account_finder",
    "finance.reference_data.account_finder_base",
    "finance.trade.trade_finder",
    "finance.trade.trade_finder_base",
]


@pytest.fixture(scope="module")
def catalog_mapping_finders():
    """Load finance_catalog_mapping.md with no external repo.

    _build_repository_from_content parses the (Catalog: my_catalog) heading and
    creates a DataCatalog directly — no iceberg connection needed.
    """
    temp_dir = tempfile.mkdtemp()
    for mod in _CATALOG_MAPPING_MODULES:
        sys.modules.pop(mod, None)
    sys.path.insert(0, temp_dir)

    mapping = load(_CATALOG_MAPPING_FILE)
    generate(mapping, temp_dir)

    from finance.reference_data.account_finder import AccountFinder  # pyright: ignore[reportMissingImports]
    from finance.trade.trade_finder import TradeFinder  # pyright: ignore[reportMissingImports]

    yield {"Account": AccountFinder(), "Trade": TradeFinder()}

    sys.path.remove(temp_dir)
    for mod in _CATALOG_MAPPING_MODULES:
        sys.modules.pop(mod, None)
    shutil.rmtree(temp_dir, ignore_errors=True)


class TestCatalogMappingFileSQL:
    """E2E: (Catalog: ...) in mapping.md flows through _build_repository_from_content into SQL."""

    def test_datastore_is_datacatalog(self):
        from model.relational import DataCatalog
        from mapping_markdown.markdown_mapping import load as md_load
        mapping = md_load(_CATALOG_MAPPING_FILE)
        from mapping_markdown.markdown_mapping import _primary_table
        from model.relational_mapping import RelationalClassMapping
        rcm = mapping.mappings[0]
        assert isinstance(rcm, RelationalClassMapping)
        table = _primary_table(rcm)
        assert isinstance(table, Table)
        assert table.schema is not None
        assert isinstance(table.schema.datastore, DataCatalog)
        assert table.schema.datastore.name == "my_catalog"

    def test_account_sql_contains_catalog_prefix(self, catalog_mapping_finders):
        account = catalog_mapping_finders["Account"]
        sql = account.find_all(
            [account.id_(), account.name()],
        ).to_sql()
        assert "my_catalog.ref_data.account_master" in sql

    def test_trade_sql_contains_catalog_prefix(self, catalog_mapping_finders):
        trade = catalog_mapping_finders["Trade"]
        sql = trade.find_all(
            None, "2024-01-01 00:00:00", [trade.symbol(), trade.price()],
        ).to_sql()
        assert "my_catalog.trading.trades" in sql


# --- from test_iceberg_catalog.py

def _make_schema_iceberg_catalog():
    return Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "symbol", StringType()),
        NestedField(3, "price", DoubleType()),
        NestedField(4, "trade_date", DateType()),
    )


class TestIcebergCatalogLoader:

    @patch("datafinder_iceberg.iceberg_catalog_reader.RestCatalog")
    def test_loads_table_from_catalog(self, MockCatalog):
        mock_iceberg_table = MagicMock()
        mock_iceberg_table.schema.return_value = _make_schema_iceberg_catalog()
        MockCatalog.return_value.load_table.return_value = mock_iceberg_table

        table = load_schema_from_catalog(
            catalog_uri="https://catalog.example.com",
            namespace="finance",
            table_name="trades",
        )

        MockCatalog.assert_called_once_with("catalog", uri="https://catalog.example.com")
        MockCatalog.return_value.load_table.assert_called_once_with(("finance", "trades"))
        assert table.name == "trades"
        assert len(table.columns) == 4
        assert table.columns[0].type == "INT"
        assert table.columns[1].type == "VARCHAR"
        assert table.columns[2].type == "DOUBLE"
        assert table.columns[3].type == "DATE"

    @patch("datafinder_iceberg.iceberg_catalog_reader.RestCatalog")
    def test_credentials_passed_to_catalog(self, MockCatalog):
        mock_iceberg_table = MagicMock()
        mock_iceberg_table.schema.return_value = _make_schema_iceberg_catalog()
        MockCatalog.return_value.load_table.return_value = mock_iceberg_table

        credentials = {"token": "my-secret-token"}
        load_schema_from_catalog(
            catalog_uri="https://catalog.example.com",
            namespace="finance",
            table_name="trades",
            credentials=credentials,
        )

        MockCatalog.assert_called_once_with(
            "catalog",
            uri="https://catalog.example.com",
            token="my-secret-token",
        )

    @patch("datafinder_iceberg.iceberg_catalog_reader.RestCatalog")
    def test_no_credentials_by_default(self, MockCatalog):
        mock_iceberg_table = MagicMock()
        mock_iceberg_table.schema.return_value = _make_schema_iceberg_catalog()
        MockCatalog.return_value.load_table.return_value = mock_iceberg_table

        load_schema_from_catalog("https://catalog.example.com", "finance", "trades")

        MockCatalog.assert_called_once_with("catalog", uri="https://catalog.example.com")


# --- from test_iceberg_loader.py

def make_schema(*fields):
    return Schema(*fields)


class TestIcebergLoader:

    def test_table_name(self):
        schema = make_schema(NestedField(1, "id", IntegerType(), required=True))
        table = schema_to_table(schema, "trades")
        assert table.name == "trades"

    def test_string_column(self):
        schema = make_schema(NestedField(1, "symbol", StringType()))
        table = schema_to_table(schema, "t")
        assert table.columns[0].name == "symbol"
        assert table.columns[0].type == "VARCHAR"

    def test_integer_column(self):
        schema = make_schema(NestedField(1, "id", IntegerType()))
        assert schema_to_table(schema, "t").columns[0].type == "INT"

    def test_long_column(self):
        schema = make_schema(NestedField(1, "qty", LongType()))
        assert schema_to_table(schema, "t").columns[0].type == "BIGINT"

    def test_double_column(self):
        schema = make_schema(NestedField(1, "price", DoubleType()))
        assert schema_to_table(schema, "t").columns[0].type == "DOUBLE"

    def test_float_column(self):
        schema = make_schema(NestedField(1, "rate", FloatType()))
        assert schema_to_table(schema, "t").columns[0].type == "FLOAT"

    def test_boolean_column(self):
        schema = make_schema(NestedField(1, "active", BooleanType()))
        assert schema_to_table(schema, "t").columns[0].type == "BOOLEAN"

    def test_date_column(self):
        schema = make_schema(NestedField(1, "trade_date", DateType()))
        assert schema_to_table(schema, "t").columns[0].type == "DATE"

    def test_timestamp_column(self):
        schema = make_schema(NestedField(1, "created_at", TimestampType()))
        assert schema_to_table(schema, "t").columns[0].type == "TIMESTAMP"

    def test_decimal_column(self):
        schema = make_schema(NestedField(1, "amount", DecimalType(18, 4)))
        assert schema_to_table(schema, "t").columns[0].type == "DECIMAL(18,4)"

    def test_struct_column(self):
        inner = StructType(NestedField(1, "street", StringType()))
        schema = make_schema(NestedField(1, "address", inner))
        assert schema_to_table(schema, "t").columns[0].type == "STRUCT"

    def test_list_column(self):
        schema = make_schema(NestedField(1, "tags", ListType(1, StringType())))
        assert schema_to_table(schema, "t").columns[0].type == "LIST"

    def test_map_column(self):
        schema = make_schema(NestedField(1, "props", MapType(1, StringType(), 2, StringType())))
        assert schema_to_table(schema, "t").columns[0].type == "MAP"

    def test_multiple_columns(self):
        schema = make_schema(
            NestedField(1, "id", IntegerType(), required=True),
            NestedField(2, "symbol", StringType()),
            NestedField(3, "price", DoubleType()),
            NestedField(4, "trade_date", DateType()),
        )
        table = schema_to_table(schema, "trades")
        assert len(table.columns) == 4
        assert table.columns[0].name == "id"
        assert table.columns[1].name == "symbol"
        assert table.columns[2].name == "price"
        assert table.columns[3].name == "trade_date"

    def test_column_owner_set(self):
        schema = make_schema(NestedField(1, "id", IntegerType()))
        table = schema_to_table(schema, "trades")
        assert table.columns[0].table is table
