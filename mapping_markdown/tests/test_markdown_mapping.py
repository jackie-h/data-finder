"""Tests of markdown_mapping.py: loading and saving a mapping, its query sets, SQL queries and milestoning schemes, and a draft from a repository."""
import os
import tempfile
from pathlib import Path
from typing import cast, TypeVar

import duckdb
import pytest

from datafinder_duckdb.duckdb_reader import DuckDBCatalogReader
from datafinder_examples import example_path
from mapping_markdown import export_json
from mapping_markdown.markdown_mapping import draft_from_repository, load, loads, save, to_markdown
from model.m3 import Class, Date, ONE_TO_ONE, ZERO_TO_ONE
from model.mapping import (
    BiTemporalMilestonePropertyMapping,
    BusinessDateAndProcessingMilestonePropertyMapping,
    NavigationPropertyMapping,
    ProcessingDateMilestonesPropertyMapping,
)
from model.relational import Column, Database, Schema, Table
from model.relational_mapping import (
    Join,
    RelationalClassMapping,
    RelationalEmbeddedSetMapping,
    RelationalPropertyMapping,
    RelationalUnionMapping,
)
from model.sql_query import SqlQueryError
from model_markdown.markdown_model import load as load_model


# --- from test_markdown_mapping.py

FIXTURE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "finance_mapping.md"))


EMBEDDED_FIXTURE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "finance_mapping_embedded.md"))


MODEL_FILE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "models", "finance.md"))


TRADE_MODEL_FILE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "models", "finance_trade.md"))


def _build_repository() -> Database:
    repo = Database("finance_db", "duckdb://test.db")
    ref_data = Schema("ref_data", repo)
    trading = Schema("trading", repo)
    Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR"), ("BRANCH_ID", "INT"), ("DESK_ID", "INT"),
                             ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref_data)
    Table("branch", [("ID", "INT"), ("CITY", "VARCHAR")], ref_data)
    Table("desk", [("ID", "INT"), ("NAME", "VARCHAR")], ref_data)
    Table("price", [("SYM", "VARCHAR"), ("PRICE", "DOUBLE"),
                    ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref_data)
    Table("trades", [("sym", "VARCHAR"), ("price", "DOUBLE"), ("is_settled", "BOOLEAN"),
                     ("account_id", "INT"), ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trading)
    Table("contractualposition", [("DATE", "DATE"), ("QUANTITY", "DOUBLE"),
                                  ("NPV", "DOUBLE"), ("ACCOUNT_ID", "INT"), ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trading)
    Table("financialmeasure", [("DATE", "DATE"), ("ACCOUNT_ID", "INT"), ("MEASURE_TYPE", "VARCHAR"),
                               ("MEASURE_VALUE", "DECIMAL(18,2)"), ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trading)
    return repo


class TestMarkdownMappingLoad:

    def setup_method(self):
        self.repo = _build_repository()
        self.mapping = load(FIXTURE, self.repo)
        self.by_class = {rcm.clazz.name: rcm for rcm in self.mapping.mappings}

    def test_mapping_title(self):
        assert self.mapping.name == "Finance Mapping"

    def test_classes_mapped(self):
        assert set(self.by_class.keys()) == {"Account", "Branch", "Desk", "Instrument", "Trade", "ContractualPosition", "FinancialMeasure"}

    def test_account_column_mappings(self):
        rcm = self.by_class["Account"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        assert by_prop["id"].target.name == "ID"
        assert by_prop["name"].target.name == "ACCT_NAME"

    def test_property_mapping_types(self):
        rcm = self.by_class["Account"]
        for pm in rcm.property_mappings:
            assert isinstance(pm, RelationalPropertyMapping)
            # branch is an association, so it maps to a join; everything else to a column
            assert isinstance(pm.target, Join if pm.property.id in ("branch", "desk") else Column)

    def test_classes_resolved_from_model_file(self):
        account = self.by_class["Account"].clazz
        assert isinstance(account, Class)
        assert account.package is not None
        assert account.package.name == "finance.reference_data"

    def test_milestoning_schemes_loaded_onto_repository(self):
        schemes = {s.name: s for s in self.repo.milestoning_schemes}
        assert set(schemes.keys()) == {"bitemporal", "processing_only", "business_date_processing"}

    def test_processing_only_scheme_columns(self):
        schemes = {s.name: s for s in self.repo.milestoning_schemes}
        s = schemes["processing_only"]
        assert s.processing_start == "in_z"
        assert s.processing_end == "out_z"
        assert s.business_date is None
        assert s.business_date_from is None

    def test_business_date_processing_scheme_columns(self):
        schemes = {s.name: s for s in self.repo.milestoning_schemes}
        s = schemes["business_date_processing"]
        assert s.business_date == "DATE"
        assert s.processing_start == "in_z"
        assert s.processing_end == "out_z"
        assert s.business_date_from is None

    def test_bitemporal_scheme_columns(self):
        schemes = {s.name: s for s in self.repo.milestoning_schemes}
        s = schemes["bitemporal"]
        assert s.processing_start == "in_z"
        assert s.processing_end == "out_z"
        assert s.business_date_from == "DATE_FROM"
        assert s.business_date_to == "DATE_TO"

    def test_table_milestoning_scheme_on_mapping(self):
        assert self.by_class["Branch"].milestone_mapping is None
        assert isinstance(self.by_class["Account"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)
        assert isinstance(self.by_class["Instrument"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)
        assert isinstance(self.by_class["Trade"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)
        assert isinstance(self.by_class["ContractualPosition"].milestone_mapping, BusinessDateAndProcessingMilestonePropertyMapping)

    def test_business_date_processing_milestone_mapping_columns(self):
        mm = self.by_class["ContractualPosition"].milestone_mapping
        assert isinstance(mm, BusinessDateAndProcessingMilestonePropertyMapping)
        assert mm._date.target.name == "DATE"
        assert mm._in.target.name == "in_z"
        assert mm._out.target.name == "out_z"

    def test_milestone_mapping_columns(self):
        mm = self.by_class["Trade"].milestone_mapping
        assert isinstance(mm, ProcessingDateMilestonesPropertyMapping)
        assert mm._in.target.name == "in_z"
        assert mm._out.target.name == "out_z"

    def test_instrument_milestoning_columns_not_in_model(self):
        instrument_cls = self.by_class["Instrument"].clazz
        assert "validFrom" not in instrument_cls.properties
        assert "validTo" not in instrument_cls.properties

    def test_instrument_milestone_mapping_built_from_synthetic_properties(self):
        mm = self.by_class["Instrument"].milestone_mapping
        assert isinstance(mm, ProcessingDateMilestonesPropertyMapping)
        assert mm._in.target.name == "in_z"
        assert mm._out.target.name == "out_z"

    def test_instrument_synthetic_milestoning_properties_in_mappings(self):
        rcm = self.by_class["Instrument"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        assert "validFrom" in by_prop
        assert "validTo" in by_prop
        assert by_prop["validFrom"].target.name == "in_z"
        assert by_prop["validTo"].target.name == "out_z"

    def test_primary_key_set_on_column(self):
        rcm = self.by_class["Account"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        assert by_prop["id"].target.primary_key is True
        assert by_prop["name"].target.primary_key is False

    def test_instrument_primary_key(self):
        rcm = self.by_class["Instrument"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        assert by_prop["symbol"].target.primary_key is True

    def test_foreign_key_on_table(self):
        rcm = self.by_class["Trade"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        trades_table = by_prop["symbol"].target.table
        # account comes from the TradeAccount association, instrument from the one-way TradeInstrument association
        assert len(trades_table.foreign_keys) == 2
        fk = next(fk for fk in trades_table.foreign_keys if fk.column.name == "account_id")
        assert fk.references.name == "ID"
        assert fk.references.table.name == "account_master"
        fk = next(fk for fk in trades_table.foreign_keys if fk.column.name == "sym")
        assert fk.references.name == "SYM"
        assert fk.references.table.name == "price"

    def test_non_fk_column_not_in_foreign_keys(self):
        rcm = self.by_class["Branch"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        branch_table = by_prop["id"].target.table
        assert len(branch_table.foreign_keys) == 0

    def test_foreign_key_on_milestoned_table(self):
        rcm = self.by_class["Account"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        account_table = by_prop["id"].target.table
        assert [(fk.column.name, fk.references.table.name) for fk in account_table.foreign_keys] == \
            [("BRANCH_ID", "branch"), ("DESK_ID", "desk")]

    def test_join_mapping_for_non_primitive_property(self):
        rcm = self.by_class["Trade"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        join = by_prop["account"].target
        assert isinstance(join, Join)
        assert join.lhs.name == "account_id"
        assert join.rhs.name == "ID"

    def test_generated_association_uses_model_name(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "#### Association: TradeAccount" in content

    def test_join_target_table(self):
        rcm = self.by_class["Trade"]
        by_prop = {pm.property.id: pm for pm in rcm.property_mappings}
        assert by_prop["account"].target.rhs.table.name == "account_master"


class TestMarkdownMappingSave:

    def setup_method(self):
        self.repo = _build_repository()
        self.mapping = load(FIXTURE, self.repo)
        packages1 = load_model(MODEL_FILE)
        known = {c.name: c for pkg in packages1 for c in pkg.children if isinstance(c, Class)}
        packages2 = load_model(TRADE_MODEL_FILE, known_classes=known)
        self.packages = packages1 + packages2

    def test_roundtrip(self):
        content = to_markdown("Finance Mapping", self.mapping, ["finance.md", "finance_trade.md"])
        repo2 = _build_repository()
        mapping2 = loads(content, self.packages, repo2)
        by_class2 = {rcm.clazz.name: rcm for rcm in mapping2.mappings}
        assert set(by_class2.keys()) == {"Account", "Branch", "Desk", "Instrument", "Trade", "ContractualPosition", "FinancialMeasure"}
        assert isinstance(by_class2["Trade"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)
        assert by_class2["Branch"].milestone_mapping is None
        assert isinstance(by_class2["Account"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)
        by_prop2 = {pm.property.id: pm for pm in by_class2["Trade"].property_mappings}
        assert isinstance(by_prop2["account"].target, Join)

    def test_roundtrip_preserves_primary_key(self):
        content = to_markdown("Finance Mapping", self.mapping, ["finance.md", "finance_trade.md"])
        repo2 = _build_repository()
        mapping2 = loads(content, self.packages, repo2)
        by_class2 = {rcm.clazz.name: rcm for rcm in mapping2.mappings}
        by_prop2 = {pm.property.id: pm for pm in by_class2["Account"].property_mappings}
        assert by_prop2["id"].target.primary_key is True
        assert by_prop2["name"].target.primary_key is False

    def test_roundtrip_preserves_foreign_key(self):
        content = to_markdown("Finance Mapping", self.mapping, ["finance.md", "finance_trade.md"])
        repo2 = _build_repository()
        mapping2 = loads(content, self.packages, repo2)
        by_class2 = {rcm.clazz.name: rcm for rcm in mapping2.mappings}
        by_prop2 = {pm.property.id: pm for pm in by_class2["Trade"].property_mappings}
        trades_table = by_prop2["symbol"].target.table
        assert {fk.column.name for fk in trades_table.foreign_keys} == {"account_id", "sym"}

    def test_generated_markdown_has_pk_column(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "| ID        | INT       | PK  | N        | id          |" in content

    def test_generated_markdown_has_fk_column(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "FK" in content

    def test_save_and_reload(self, tmp_path):
        temp_path = str(tmp_path / "mapping.md")
        save(temp_path, "Finance Mapping", self.mapping, [MODEL_FILE, TRADE_MODEL_FILE])
        repo2 = _build_repository()
        mapping2 = load(temp_path, repo2)
        assert len(mapping2.mappings) == 7

    def test_generated_markdown_has_model_reference(self):
        content = to_markdown("Finance Mapping", self.mapping, ["finance.md", "finance_trade.md"])
        assert "## Model: finance.md" in content
        assert "## Model: finance_trade.md" in content

    def test_generated_markdown_has_repository(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "## DataStore: finance_db" in content

    def test_generated_markdown_has_schemas(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "### Schema: ref_data" in content
        assert "### Schema: trading" in content

    def test_generated_markdown_has_milestoning_schemes(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "bitemporal" in content
        assert "processing_only" in content

    def test_generated_markdown_has_association(self):
        content = to_markdown("Finance Mapping", self.mapping)
        assert "#### Association: TradeAccount" in content


SPLIT_FIXTURE = os.path.join(os.path.dirname(__file__), "finance_mapping_split.md")


class TestMarkdownMappingSplitLoad:
    """Load via a parent file that references per-schema files."""

    def setup_method(self):
        self.mapping = load(SPLIT_FIXTURE)
        self.by_class = {rcm.clazz.name: rcm for rcm in self.mapping.mappings}

    def test_classes_mapped(self):
        assert set(self.by_class.keys()) == {"Account", "Instrument", "Trade"}

    def test_repository_built_from_parent(self):
        table = self.by_class["Account"].property_mappings[0].target.table
        assert table.schema.datastore.name == "finance_db"

    def test_schemas_from_included_files(self):
        account_table = self.by_class["Account"].property_mappings[0].target.table
        trade_table = self.by_class["Trade"].property_mappings[0].target.table
        assert account_table.schema.name == "ref_data"
        assert trade_table.schema.name == "trading"

    def test_milestoning_resolved(self):
        assert isinstance(self.by_class["Trade"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)

    def test_join_resolved(self):
        by_prop = {pm.property.id: pm for pm in self.by_class["Trade"].property_mappings}
        assert isinstance(by_prop["account"].target, Join)


class TestMarkdownMappingLoadNoRepository:

    def setup_method(self):
        self.mapping = load(FIXTURE)
        self.by_class = {rcm.clazz.name: rcm for rcm in self.mapping.mappings}

    def test_classes_mapped(self):
        assert set(self.by_class.keys()) == {"Account", "Branch", "Desk", "Instrument", "Trade", "ContractualPosition", "FinancialMeasure"}

    def test_repository_built_from_markdown(self):
        table = self.by_class["Account"].property_mappings[0].target.table
        assert table.schema.datastore.name == "finance_db"

    def test_schemas_built_from_markdown(self):
        account_table = self.by_class["Account"].property_mappings[0].target.table
        instrument_table = self.by_class["Instrument"].property_mappings[0].target.table
        assert account_table.schema.name == "ref_data"
        assert instrument_table.schema.name == "ref_data"

    def test_columns_built_from_markdown(self):
        by_prop = {pm.property.id: pm for pm in self.by_class["Account"].property_mappings}
        assert by_prop["id"].target.name == "ID"
        assert by_prop["id"].target.type == "INT"

    def test_milestoning_resolved_from_markdown(self):
        assert isinstance(self.by_class["Trade"].milestone_mapping, ProcessingDateMilestonesPropertyMapping)

    def test_join_resolved_from_markdown(self):
        by_prop = {pm.property.id: pm for pm in self.by_class["Trade"].property_mappings}
        assert isinstance(by_prop["account"].target, Join)


class TestAssociationWithoutFkInTableSection:
    """Association mapping must work even when the FK column is not listed as a property
    in the Table section. Previously, omitting account_id from the Trade table properties
    caused the association to be silently dropped."""

    _MAPPING = """\
# Finance Mapping

## Model: finance.md
## Model: finance_trade.md

## DataStore: finance_db (Database)

### Schema: ref_data

#### Table: account_master → Account

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|----------|
| ID        | INT     | PK  | N        | id       |
| ACCT_NAME | VARCHAR |     | Y        | name     |

### Schema: trading

#### Table: trades → Trade

| Column     | Type    | Key | Nullable | Property ID   |
|------------|---------|-----|----------|------------|
| sym        | VARCHAR |     | Y        | symbol     |
| price      | DOUBLE  |     | Y        | price      |
| is_settled | BOOLEAN |     | Y        | isSettled  |

#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| account_id    | account_master | ID            |
"""

    def setup_method(self):
        repo = Database("finance_db", "duckdb://test.db")
        ref_data = Schema("ref_data", repo)
        trading = Schema("trading", repo)
        Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR")], ref_data)
        Table(
            "trades",
            [
                ("sym", "VARCHAR"),
                ("price", "DOUBLE"),
                ("is_settled", "BOOLEAN"),
                ("account_id", "INT"),
            ],
            trading,
        )
        known = {}
        packages1 = load_model(MODEL_FILE, known_classes=known)
        known.update({c.name: c for pkg in packages1 for c in pkg.children if isinstance(c, Class)})
        packages2 = load_model(TRADE_MODEL_FILE, known_classes=known)
        packages = packages1 + packages2
        mapping = loads(self._MAPPING, packages, repo)
        self.by_class = {rcm.clazz.name: rcm for rcm in mapping.mappings}

    def test_trade_class_mapped(self):
        assert "Trade" in self.by_class

    def test_association_property_resolved(self):
        """account property must appear in Trade's property mappings despite account_id being absent
        from the Table section."""
        by_prop = {pm.property.id: pm for pm in self.by_class["Trade"].property_mappings}
        assert "account" in by_prop, (
            "account navigation property missing — association was not resolved "
            "when FK column was absent from the Table property list"
        )

    def test_association_join_target(self):
        by_prop = {pm.property.id: pm for pm in self.by_class["Trade"].property_mappings}
        join = by_prop["account"].target
        assert isinstance(join, Join)
        assert join.lhs.name == "account_id"
        assert join.rhs.name == "ID"

    def test_foreign_key_added(self):
        by_prop = {pm.property.id: pm for pm in self.by_class["Trade"].property_mappings}
        trades_table = by_prop["symbol"].target.table
        assert len(trades_table.foreign_keys) == 1
        fk = trades_table.foreign_keys[0]
        assert fk.column.name == "account_id"
        assert fk.references.name == "ID"


class TestInfiniteDatetimeMarkdownParsing:

    _MAPPING_WITH_INFINITE = """\
# Finance Mapping

## DataStore: finance_db (Database)

| Scheme          | processing_start | processing_end | business_date | business_date_from | business_date_to | infinite_datetime         |
|-----------------|------------------|----------------|---------------|--------------------|------------------|---------------------------|
| processing_only | in_z             | out_z          |               |                    |                  | 9999-12-31 23:59:59       |
| open_ended      | in_z             | out_z          |               |                    |                  |                           |

### Schema: trading

#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|----------|
| in_z   | TIMESTAMP |     | Y        | validFrom  |
| out_z  | TIMESTAMP |     | Y        | validTo    |
"""

    def setup_method(self):
        from mapping_markdown.markdown_mapping import _md_parser, _build_repository_from_content, _loads_from_nodes
        from markdown_it.tree import SyntaxTreeNode
        root = SyntaxTreeNode(_md_parser.parse(self._MAPPING_WITH_INFINITE))
        nodes = root.children
        repo = _build_repository_from_content(nodes)
        assert repo is not None
        # milestoning schemes are populated inside _loads_from_nodes
        _loads_from_nodes(nodes, packages=[], repository=repo)
        self.repo = repo
        self.schemes = {s.name: s for s in self.repo.milestoning_schemes}

    def test_infinite_datetime_parsed_when_set(self):
        assert self.schemes["processing_only"].processing_infinite_datetime == "9999-12-31 23:59:59"

    def test_infinite_datetime_is_none_when_blank(self):
        assert self.schemes["open_ended"].processing_infinite_datetime is None

    def test_infinite_datetime_flows_to_milestone_mapping(self):
        from mapping_markdown.markdown_mapping import _md_parser, _build_repository_from_content, _loads_from_nodes
        from markdown_it.tree import SyntaxTreeNode
        root = SyntaxTreeNode(_md_parser.parse(self._MAPPING_WITH_INFINITE))
        nodes = root.children
        repo = _build_repository_from_content(nodes)
        assert repo is not None
        _loads_from_nodes(nodes, packages=[], repository=repo)
        schemes = {s.name: s for s in repo.milestoning_schemes}
        assert schemes["processing_only"].processing_infinite_datetime == "9999-12-31 23:59:59"
        assert schemes["open_ended"].processing_infinite_datetime is None
        # one infinite_datetime column gives the same infinity to both axes of a scheme
        assert schemes["processing_only"].business_infinite_datetime == "9999-12-31 23:59:59"
        assert schemes["open_ended"].business_infinite_datetime is None


class TestDuplicateClassMappingValidation:

    _DUPLICATE_MAPPING = """\
# Duplicate Mapping

## DataStore: test_db (Database)

### Schema: hr

#### Table: accounts → Account

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |

#### Table: accounts_copy → Account

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |
"""

    def test_duplicate_class_in_markdown_raises(self):
        import pytest
        from model.m3 import Package, Class, Property, Integer, String
        from model.relational import Database, Schema, Table

        pkg = Package("test")
        Class("Account", [
            Property("Id", "id", Integer, ONE_TO_ONE),
            Property("Name", "name", String, ZERO_TO_ONE),
        ], pkg)

        db = Database("test_db", "duckdb://test.db")
        schema = Schema("hr", db)
        Table("accounts", [("id", "INT"), ("name", "VARCHAR")], schema)
        Table("accounts_copy", [("id", "INT"), ("name", "VARCHAR")], schema)

        with pytest.raises(ValueError, match="Class 'Account' is mapped more than once"):
            loads(self._DUPLICATE_MAPPING, packages=[pkg], datastore=db)


class TestUnknownPropertyValidation:

    _MAPPING = """\
# Unknown Property Mapping

## DataStore: test_db (Database)

### Schema: hr

#### Table: accounts → Account

| Column  | Type    | Key | Nullable | Property ID |
|---------|---------|-----|----------|-------------|
| id      | INT     | PK  | N        | id          |
| bogus   | VARCHAR |     | Y        | bogus       |
"""

    def test_unknown_property_raises(self):
        from model.m3 import Package, Class, Property, Integer
        from model.relational import Database, Schema, Table

        pkg = Package("test")
        Class("Account", [Property("Id", "id", Integer, ONE_TO_ONE)], pkg)

        db = Database("test_db", "duckdb://test.db")
        schema = Schema("hr", db)
        Table("accounts", [("id", "INT"), ("bogus", "VARCHAR")], schema)

        with pytest.raises(ValueError, match="Property 'bogus' not found in class 'Account'"):
            loads(self._MAPPING, packages=[pkg], datastore=db)


class TestDuplicateAssociationMapping:

    _MAPPING = """\
# Finance Mapping

## Model: finance.md
## Model: finance_trade.md

## DataStore: finance_db (Database)

### Schema: ref_data

#### Table: account_master → Account

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        | id          |
| ACCT_NAME | VARCHAR |     | Y        | name        |

### Schema: trading

#### Table: trades → Trade

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|-------------|
| sym        | VARCHAR |     | Y        | symbol      |
| price      | DOUBLE  |     | Y        | price       |

#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| account_id    | account_master | ID            |

#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| account_id    | account_master | ID            |
"""

    def setup_method(self):
        self._repo = Database("finance_db", "duckdb://test.db")
        ref_data = Schema("ref_data", self._repo)
        trading = Schema("trading", self._repo)
        Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR")], ref_data)
        Table(
            "trades",
            [
                ("sym", "VARCHAR"),
                ("price", "DOUBLE"),
                ("account_id", "INT"),
            ],
            trading,
        )
        known = {}
        packages1 = load_model(MODEL_FILE, known_classes=known)
        known.update({c.name: c for pkg in packages1 for c in pkg.children if isinstance(c, Class)})
        packages2 = load_model(TRADE_MODEL_FILE, known_classes=known)
        self._packages = packages1 + packages2

    def test_duplicate_association_raises(self):
        with pytest.raises(ValueError, match="already mapped"):
            loads(self._MAPPING, self._packages, self._repo)


class TestAssociationBeforeTableRaises:

    _MAPPING = """\
# Finance Mapping

## Model: finance.md
## Model: finance_trade.md

## DataStore: finance_db (Database)

### Schema: ref_data

#### Table: account_master → Account

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        | id          |
| ACCT_NAME | VARCHAR |     | Y        | name        |

### Schema: trading

#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| account_id    | account_master | ID            |

#### Table: trades → Trade

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| sym    | VARCHAR |     | Y        | symbol      |
| price  | DOUBLE  |     | Y        | price       |
"""

    def setup_method(self):
        self._repo = Database("finance_db", "duckdb://test.db")
        ref_data = Schema("ref_data", self._repo)
        trading = Schema("trading", self._repo)
        Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR")], ref_data)
        Table(
            "trades",
            [("sym", "VARCHAR"), ("price", "DOUBLE"), ("account_id", "INT")],
            trading,
        )
        known = {}
        packages1 = load_model(MODEL_FILE, known_classes=known)
        known.update({c.name: c for pkg in packages1 for c in pkg.children if isinstance(c, Class)})
        packages2 = load_model(TRADE_MODEL_FILE, known_classes=known)
        self._packages = packages1 + packages2

    def test_association_before_table_raises(self):
        with pytest.raises(ValueError, match="no Table section defined before"):
            loads(self._MAPPING, self._packages, self._repo)


class TestColumnMappingHeaderValidation:

    def _mapping_with_headers(self, header_row: str, separator_row: str) -> str:
        return f"""\
# Test Mapping

## DataStore: test_db (Database)

### Schema: hr

#### Table: accounts → Account

{header_row}
{separator_row}
| id     | INT | PK  | N        | id   |
"""

    def _make_repo_and_pkg(self):
        from model.m3 import Package, Class, Property, Integer
        from model.relational import Database, Schema, Table
        pkg = Package("test")
        Class("Account", [Property("Id", "id", Integer, ONE_TO_ONE)], pkg)
        db = Database("test_db", "duckdb://test.db")
        Table("accounts", [("id", "INT")], Schema("hr", db))
        return pkg, db

    def test_property_column_raises(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Nullable | Property |",
            "|--------|------|-----|----------|----------|",
        )
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="unexpected headers.*'Property'.*expected.*'Property ID'"):
            loads(content, packages=[pkg], datastore=db)

    def test_wrong_order_raises(self):
        content = self._mapping_with_headers(
            "| Type | Column | Key | Nullable | Property ID |",
            "|------|--------|-----|----------|-------------|",
        )
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content, packages=[pkg], datastore=db)

    def test_missing_property_id_raises(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Nullable |",
            "|--------|------|-----|----------|",
        )
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content, packages=[pkg], datastore=db)

    def test_correct_headers_accepted(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Nullable | Property ID |",
            "|--------|------|-----|----------|-------------|",
        )
        pkg, db = self._make_repo_and_pkg()
        mapping = loads(content, packages=[pkg], datastore=db)
        assert len(mapping.mappings) == 1

    def test_nullable_is_read_and_written(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Nullable | Property ID |",
            "|--------|------|-----|----------|-------------|",
        ) + "| name   | VARCHAR |  | Y        | name |\n| code   | VARCHAR |  | N        | code |\n"
        from model.m3 import Package, Class, Property, Integer, String
        pkg = Package("test")
        Class("Account", [Property("Id", "id", Integer, ONE_TO_ONE), Property("Name", "name", String, ZERO_TO_ONE),
                          Property("Code", "code", String, ZERO_TO_ONE)], pkg)
        mapping = loads(content, packages=[pkg])
        cols = {pm.target.name: pm.target for pm in mapping.mappings[0].property_mappings}
        assert (cols["id"].nullable, cols["name"].nullable, cols["code"].nullable) == (False, True, False)
        assert "| code" in to_markdown("Test Mapping", mapping)

    def test_missing_nullable_raises(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Property ID |",
            "|--------|------|-----|-------------|",
        )
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="unexpected headers.*'Nullable'"):
            loads(content, packages=[pkg], datastore=db)

    def test_invalid_nullable_value_raises(self):
        content = self._mapping_with_headers(
            "| Column | Type | Key | Nullable | Property ID |",
            "|--------|------|-----|----------|-------------|",
        ).replace("| N        |", "| maybe    |")
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="Nullable 'maybe' — expected Y or N"):
            loads(content, packages=[pkg], datastore=db)


class TestMilestonedWithMissingColumns:

    _BASE = """\
# Test Mapping

## DataStore: test_db (Database)

| Scheme          | processing_start | processing_end | business_date | business_date_from | business_date_to |
|-----------------|------------------|----------------|---------------|--------------------|------------------|
| processing_only | in_z             | out_z          |               |                    |                  |
| biz_date        | in_z             | out_z          | biz_date      |                    |                  |

### Schema: hr

"""

    def _make_repo_and_pkg(self, milestoning_columns=("in_z", "out_z")):
        from model.m3 import Package, Class, Property, String
        pkg = Package("test")
        Class("Trade", [Property("Symbol", "symbol", String, ZERO_TO_ONE)], pkg)
        db = Database("test_db", "duckdb://test.db")
        Table("trades", [("sym", "VARCHAR")] + [(name, "TIMESTAMP") for name in milestoning_columns], Schema("hr", db))
        return pkg, db

    def test_missing_processing_start_raises(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
| out_z  | TIMESTAMP |     | Y        | validTo     |
"""
        pkg, db = self._make_repo_and_pkg(("out_z",))
        with pytest.raises(ValueError, match="missing required column 'in_z'"):
            loads(content, packages=[pkg], datastore=db)

    def test_missing_processing_end_raises(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
| in_z   | TIMESTAMP |     | Y        | validFrom   |
"""
        pkg, db = self._make_repo_and_pkg(("in_z",))
        with pytest.raises(ValueError, match="missing required column 'out_z'"):
            loads(content, packages=[pkg], datastore=db)

    def test_missing_both_processing_columns_raises(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| sym    | VARCHAR |     | Y        | symbol      |
"""
        pkg, db = self._make_repo_and_pkg(())
        with pytest.raises(ValueError, match="missing required column"):
            loads(content, packages=[pkg], datastore=db)

    def test_unknown_scheme_raises(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: no_such_scheme)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
| in_z   | TIMESTAMP |     | Y        | validFrom   |
| out_z  | TIMESTAMP |     | Y        | validTo     |
"""
        pkg, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="milestoning scheme 'no_such_scheme' not found"):
            loads(content, packages=[pkg], datastore=db)

    def test_error_message_includes_table_and_class(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| sym    | VARCHAR |     | Y        | symbol      |
"""
        pkg, db = self._make_repo_and_pkg(())
        with pytest.raises(ValueError, match="Table 'trades'.*'Trade'"):
            loads(content, packages=[pkg], datastore=db)

    def test_a_column_with_no_property_id_is_mapped_to_the_property_of_its_id(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
"""
        pkg, db = self._make_repo_and_pkg()
        mapping = loads(content, packages=[pkg], datastore=db)
        ids = {pm.property.id: pm.target.name for pm in mapping.mappings[0].property_mappings}
        assert ids == {"symbol": "sym", "validFrom": "in_z", "validTo": "out_z"}

    def test_a_model_that_declares_a_milestoning_property_is_refused(self):
        from model.m3 import Package, Class, Property, String, DateTime
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
| in_z   | TIMESTAMP |     | Y        | validFrom   |
| out_z  | TIMESTAMP |     | Y        | validTo     |
"""
        pkg = Package("test")
        Class("Trade", [Property("Symbol", "symbol", String, ZERO_TO_ONE), Property("Valid From", "validFrom", DateTime, ONE_TO_ONE)], pkg)
        _, db = self._make_repo_and_pkg()
        with pytest.raises(ValueError, match="declares the property 'validFrom'.*remove it from the model"):
            loads(content, packages=[pkg], datastore=db)

    def test_all_columns_present_succeeds(self):
        content = self._BASE + """\
#### Table: trades → Trade (milestoning: processing_only)

| Column | Type      | Key | Nullable | Property ID |
|--------|-----------|-----|----------|-------------|
| sym    | VARCHAR   |     | Y        | symbol      |
| in_z   | TIMESTAMP |     | Y        | validFrom   |
| out_z  | TIMESTAMP |     | Y        | validTo     |
"""
        pkg, db = self._make_repo_and_pkg()
        mapping = loads(content, packages=[pkg], datastore=db)
        assert isinstance(mapping.mappings[0].milestone_mapping, ProcessingDateMilestonesPropertyMapping)


class TestEmbeddedMapping:
    """Structural assertions load the real finance_mapping_embedded.md example (so the same
    mapping can be exercised by other language implementations); only the parser's error-path
    validation — which by definition can't live in a valid example file — uses inline content."""

    def setup_method(self):
        self.mapping = load(EMBEDDED_FIXTURE)
        self.by_class = {rcm.clazz.name: rcm for rcm in self.mapping.mappings}

    def _account_join(self):
        rcm = self.by_class["Trade"]
        pm = next(pm for pm in rcm.property_mappings if pm.property.id == "account")
        assert isinstance(pm.target, Join)
        return pm.target

    def test_one_hop_dotted_property_id_builds_embedded_set_mapping(self):
        join = self._account_join()
        assert join.embedded is not None
        assert join.embedded.clazz.name == "Account"
        leaf = next(pm for pm in join.embedded.property_mappings if pm.property.id == "name")
        assert isinstance(leaf.target, Column)
        assert leaf.target.name == "acct_name"

    def test_two_hop_dotted_property_id_builds_nested_embedded_set_mapping(self):
        join = self._account_join()
        assert join.embedded is not None
        branch_pm = next(pm for pm in join.embedded.property_mappings if pm.property.id == "branch")
        assert isinstance(branch_pm.target, RelationalEmbeddedSetMapping)
        assert branch_pm.target.clazz.name == "Branch"
        city_pm = branch_pm.target.property_mappings[0]
        assert city_pm.property.id == "city"
        assert isinstance(city_pm.target, Column)
        assert city_pm.target.name == "branch_city"

    def test_non_embedded_association_property_still_uses_real_join(self):
        # Account.branch itself (not just city) resolves to a real Join, independent of embedding.
        rcm = self.by_class["Account"]
        pm = next(pm for pm in rcm.property_mappings if pm.property.id == "branch")
        assert isinstance(pm.target, Join)
        assert pm.target.rhs.table is not None
        assert pm.target.rhs.table.name == "branch_master"

    def test_roundtrip_preserves_embedded_mapping(self, tmp_path):
        content = to_markdown("Finance Mapping Embedded", self.mapping, model_paths=[MODEL_FILE, TRADE_MODEL_FILE])
        assert "account.name" in content and "account.branch.city" in content

        # a mapping written to another folder names its models by absolute path
        tmp = tmp_path / "mapping.md"
        tmp.write_text(content, encoding="utf-8")
        mapping2 = load(str(tmp))
        rcm = next(m for m in mapping2.mappings if m.clazz.name == "Trade")
        pm = next(pm for pm in rcm.property_mappings if pm.property.id == "account")
        branch_pm = next(p for p in pm.target.embedded.property_mappings if p.property.id == "branch")
        city_pm = branch_pm.target.property_mappings[0]
        assert city_pm.property.id == "city" and city_pm.target.name == "branch_city"


class TestEmbeddedMappingErrors:
    """Parser validation for malformed embedded mappings — these can't live in a valid example
    file by definition, so they use minimal inline content."""

    _MAPPING = """\
# Finance Mapping

## Model: finance.md
## Model: finance_trade.md

## DataStore: finance_db (Database)

### Schema: ref_data

#### Table: account_master → Account

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        | id          |
| ACCT_NAME | VARCHAR |     | Y        | name        |

### Schema: trading

#### Table: trades → Trade

| Column     | Type    | Key | Nullable | Property ID  |
|------------|---------|-----|----------|--------------|
| sym        | VARCHAR |     | Y        | symbol       |
| price      | DOUBLE  |     | Y        | price        |
| account_id | INT     | FK  | Y        | account      |
| acct_name  | VARCHAR |     | Y        | account.name |

#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|----------------|----------------|---------------|
| account_id     | account_master | ID            |
"""

    def _build_repo(self) -> Database:
        repo = Database("finance_db", "duckdb://test.db")
        ref_data = Schema("ref_data", repo)
        trading = Schema("trading", repo)
        Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR")], ref_data)
        Table(
            "trades",
            [("sym", "VARCHAR"), ("price", "DOUBLE"), ("account_id", "INT"),
             ("acct_name", "VARCHAR")],
            trading,
        )
        return repo

    def _build_packages(self):
        known = {}
        packages1 = load_model(MODEL_FILE, known_classes=known)
        known.update({c.name: c for pkg in packages1 for c in pkg.children if isinstance(c, Class)})
        packages2 = load_model(TRADE_MODEL_FILE, known_classes=known)
        return packages1 + packages2

    def test_unresolvable_nav_segment_raises(self):
        content = self._MAPPING.replace("account.name", "bogus.name")
        packages = self._build_packages()
        with pytest.raises(ValueError, match="could not resolve navigation property 'bogus'"):
            loads(content, packages, self._build_repo())

    def test_unresolvable_leaf_property_raises(self):
        content = self._MAPPING.replace("account.name", "account.bogus")
        packages = self._build_packages()
        with pytest.raises(ValueError, match="property 'bogus' not found"):
            loads(content, packages, self._build_repo())

    def test_embedded_without_association_maps_without_a_join(self):
        content = self._MAPPING.replace(
            """#### Association: TradeAccount

| Source Column | Target Table   | Target Column |
|----------------|----------------|---------------|
| account_id     | account_master | ID            |
""",
            "",
        )
        packages = self._build_packages()
        mapping = loads(content, packages, self._build_repo())
        trade = next(m for m in mapping.mappings if m.clazz.name == "Trade")
        account = next(pm for pm in trade.property_mappings if pm.property.id == "account")
        assert isinstance(account.target, RelationalEmbeddedSetMapping)
        assert [pm.property.id for pm in account.target.property_mappings] == ["name"]
        written = to_markdown("Finance Mapping", mapping)
        assert "account.name" in written and "Association: TradeAccount" not in written


class TestBusinessDateRangeScheme:
    """A scheme with a business date range and no processing columns."""

    _FILE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "business_range_mapping.md"))

    @staticmethod
    def _repo() -> Database:
        repo = Database("rates_db", "duckdb://test.db")
        Table("rates", [("code", "VARCHAR"), ("amount", "DOUBLE"),
                        ("from_z", "DATE"), ("thru_z", "DATE")], Schema("mkt", repo))
        return repo

    def test_it_loads_as_a_business_date_range_mapping(self):
        from model.mapping import BusinessDateRangeMilestonePropertyMapping
        mapping = load(self._FILE, self._repo())
        mm = mapping.mappings[0].milestone_mapping
        assert type(mm) is BusinessDateRangeMilestonePropertyMapping
        assert (mm._date_from.target.name, mm._date_to.target.name) == ("from_z", "thru_z")

    def test_it_is_written_back_with_its_scheme(self):
        mapping = load(self._FILE, self._repo())
        assert "(milestoning: business_date_range)" in to_markdown("Rates", mapping, ["business_range_model.md"])

    def test_a_missing_range_column_is_refused(self, tmp_path):
        folder = os.path.dirname(self._FILE)
        (tmp_path / "business_range_model.md").write_text(open(os.path.join(folder, "..", "models", "business_range_model.md")).read())
        content = open(self._FILE).read().replace("../models/", "")
        (tmp_path / "mapping.md").write_text(content)
        repo = Database("rates_db", "duckdb://test.db")
        Table("rates", [("code", "VARCHAR"), ("amount", "DOUBLE"), ("from_z", "DATE")], Schema("mkt", repo))
        with pytest.raises(ValueError, match="missing required column 'thru_z'"):
            load(str(tmp_path / "mapping.md"), repo)

    def test_the_range_columns_are_dates_and_have_accessors_without_a_row(self, tmp_path):
        folder = os.path.dirname(self._FILE)
        (tmp_path / "business_range_model.md").write_text(open(os.path.join(folder, "..", "models", "business_range_model.md")).read())
        content = open(self._FILE).read().replace("../models/", "").replace("| thru_z | DATE    |     | Y        | businessThru |\n", "")
        (tmp_path / "mapping.md").write_text(content)
        mapping = load(str(tmp_path / "mapping.md"), self._repo())
        by_id = {pm.property.id: pm.property for pm in mapping.mappings[0].property_mappings}
        assert by_id["businessThru"].type is Date


class TestProcessingSnapshotScheme:
    """A scheme with one processing_datetime column and nothing else."""

    _FILE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "processing_snapshot_mapping.md"))

    @staticmethod
    def _repo() -> Database:
        repo = Database("snapshots_db", "duckdb://test.db")
        schema = Schema("mkt", repo)
        Table("quotes", [("id", "INT"), ("symbol", "VARCHAR"), ("price", "DOUBLE"),
                         ("taken_at", "TIMESTAMP")], schema)
        Table("positions", [("id", "INT"), ("symbol", "VARCHAR")], schema)
        return repo

    def test_it_loads_as_a_processing_snapshot_mapping(self):
        from model.mapping import SingleProcessingDatetimeMilestonePropertyMapping
        mapping = load(self._FILE, self._repo())
        quote = next(m for m in mapping.mappings if m.clazz.name == "Quote")
        assert type(quote.milestone_mapping) is SingleProcessingDatetimeMilestonePropertyMapping
        assert quote.milestone_mapping._datetime.target.name == "taken_at"

    def test_it_is_written_back_with_its_scheme_and_column(self):
        repo = self._repo()
        mapping = load(self._FILE, repo)
        text = to_markdown("Snapshots", mapping, ["processing_snapshot_model.md"])
        assert "(milestoning: processing_snapshot)" in text
        assert "processing_datetime" in text

    def test_a_mapping_without_a_snapshot_is_written_without_the_column(self):
        repo = _build_repository()
        mapping = load(FIXTURE, repo)
        assert "processing_datetime" not in to_markdown("Finance", mapping, ["finance.md"])

    def test_a_missing_snapshot_column_is_refused(self, tmp_path):
        folder = os.path.dirname(self._FILE)
        (tmp_path / "processing_snapshot_model.md").write_text(open(os.path.join(folder, "..", "models", "processing_snapshot_model.md")).read())
        content = open(self._FILE).read().replace("../models/", "")
        (tmp_path / "mapping.md").write_text(content)
        repo = Database("snapshots_db", "duckdb://test.db")
        schema = Schema("mkt", repo)
        Table("quotes", [("id", "INT"), ("symbol", "VARCHAR"), ("price", "DOUBLE")], schema)
        Table("positions", [("id", "INT"), ("symbol", "VARCHAR")], schema)
        with pytest.raises(ValueError, match="missing required column 'taken_at'"):
            load(str(tmp_path / "mapping.md"), repo)

    def test_a_snapshot_cannot_be_combined_with_another_processing_or_business_column(self, tmp_path):
        folder = os.path.dirname(self._FILE)
        (tmp_path / "processing_snapshot_model.md").write_text(open(os.path.join(folder, "..", "models", "processing_snapshot_model.md")).read())
        content = open(self._FILE).read().replace("../models/", "").replace(
            "| processing_snapshot |                  |                | taken_at            |               |",
            "| processing_snapshot | in_z             | out_z          | taken_at            |               |")
        (tmp_path / "mapping.md").write_text(content)
        with pytest.raises(ValueError, match="cannot be combined with processing_start, processing_end"):
            load(str(tmp_path / "mapping.md"), self._repo())


JOINS_FIXTURE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "joins_through_tables_mapping.md"))


def _table_name(column) -> str:
    assert column.table is not None
    return column.table.name


class TestJoinsThroughTables:
    """A property of an embedded object that reaches another table, and a property mapped through other tables: the
    joins_through_tables example."""

    def setup_method(self):
        self.mapping = load(JOINS_FIXTURE)
        self.employee = next(rcm for rcm in self.mapping.mappings if rcm.clazz.name == "Employee")

    def _pm(self, property_id):
        return next(pm for pm in self.employee.property_mappings if pm.property.id == property_id)

    def test_a_property_of_an_embedded_object_is_a_join_inside_it(self):
        home = self._pm("home").target
        assert isinstance(home, RelationalEmbeddedSetMapping)
        country = next(pm for pm in home.property_mappings if pm.property.id == "country")
        assert isinstance(country.target, Join) and country.target.resolved
        assert _table_name(country.target.rhs) == "countries" and country.target.rhs.name == "code"

    def test_the_embedded_join_starts_from_the_foreign_key_column_of_the_owning_row(self):
        country = next(pm for pm in self._pm("home").target.property_mappings if pm.property.id == "country")
        (first_from, first_to), = country.target.via
        assert (_table_name(first_from), first_from.name) == ("employees", "postcode")
        assert (_table_name(first_to), first_to.name) == ("postcode_areas", "postcode")
        assert (_table_name(country.target.lhs), country.target.lhs.name) == ("postcode_areas", "country_code")

    def test_the_other_properties_of_the_embedded_object_stay_columns(self):
        street = next(pm for pm in self._pm("home").target.property_mappings if pm.property.id == "street")
        assert isinstance(street.target, Column) and street.target.name == "street"

    def test_an_association_with_several_rows_is_a_path_through_tables(self):
        join = self._pm("site").target
        assert isinstance(join, Join)
        assert [(_table_name(a), a.name, _table_name(b), b.name) for a, b in join.via] == [
            ("employees", "department_code", "departments", "code"), ("departments", "cost_centre_code", "cost_centres", "code")]
        assert (_table_name(join.lhs), join.lhs.name, _table_name(join.rhs), join.rhs.name) == \
            ("cost_centres", "site_code", "sites", "code")

    def test_an_association_with_one_row_has_no_hops_before_it(self):
        mapping = load(FIXTURE)
        trade = next(rcm for rcm in mapping.mappings if rcm.clazz.name == "Trade")
        join = next(pm.target for pm in trade.property_mappings if isinstance(pm.target, Join))
        assert join.via == []

    def test_a_table_no_class_is_mapped_to_can_be_joined_through(self):
        assert not any(rcm.clazz.name in ("postcode_areas", "assignments", "departments", "cost_centres") for rcm in self.mapping.mappings)

    def test_the_mapping_is_written_back_the_way_it_was_read(self, tmp_path):
        written = to_markdown("Joins Through Tables Mapping", self.mapping, ["joins_through_tables_model.md"])
        (tmp_path / "joins_through_tables_model.md").write_text(
            open(os.path.join(os.path.dirname(JOINS_FIXTURE), "..", "models", "joins_through_tables_model.md")).read())
        (tmp_path / "again.md").write_text(written)
        assert to_markdown("Joins Through Tables Mapping", load(str(tmp_path / "again.md")),
                           ["joins_through_tables_model.md"]) == written
        assert "(embedded in Employee.home)" in written

    def _with(self, tmp_path, old, new):
        content = open(JOINS_FIXTURE).read().replace("../models/", "")
        assert old in content
        (tmp_path / "joins_through_tables_model.md").write_text(
            open(os.path.join(os.path.dirname(JOINS_FIXTURE), "..", "models", "joins_through_tables_model.md")).read())
        (tmp_path / "mapping.md").write_text(content.replace(old, new))
        return str(tmp_path / "mapping.md")

    def test_a_property_of_an_embedded_object_with_no_association_is_refused(self, tmp_path):
        path = self._with(tmp_path, "#### Association: AddressCountry (embedded in Employee.home)",
                          "#### Association: ThereIsNoSuchAssociation")
        with pytest.raises(ValueError, match="reaches another table"):
            load(path)

    def test_an_association_for_an_embedded_object_that_names_no_such_property_is_refused(self, tmp_path):
        path = self._with(tmp_path, "(embedded in Employee.home)", "(embedded in Employee.work)")
        with pytest.raises(ValueError, match="no property 'work.country' is mapped"):
            load(path)

    def test_a_row_must_start_from_a_column_of_the_table_the_row_before_reached(self, tmp_path):
        path = self._with(tmp_path, "| country_code  | countries      | code          |\n\n#### Table: assignments",
                          "| name          | countries      | code          |\n\n#### Table: assignments")
        # the unresolved association is skipped with a warning, so the property is left unmapped and loading says so
        with pytest.raises(ValueError):
            load(path)

    def _milestoned_areas(self, tmp_path, scheme):
        """The mapping with a scheme on the table of areas, which no class is mapped to (a table on the way may be milestoned)."""
        path = self._with(tmp_path, "#### Table: postcode_areas\n", f"#### Table: postcode_areas (milestoning: {scheme})\n")
        text = open(path).read().replace("### Schema: hr", """| Scheme              | processing_start | processing_end | business_date | business_date_from | business_date_to |
|---------------------|------------------|----------------|---------------|--------------------|------------------|
| business_date_range |                  |                |               | valid_from         | valid_to         |

### Schema: hr""").replace("| country_code | VARCHAR |     | Y        |             |",
                         "| country_code | VARCHAR |     | Y        |             |\n| valid_from   | DATE    |     | Y        |             |\n| valid_to     | DATE    |     | Y        |             |")
        open(path, "w").write(text)
        return path

    def test_a_link_table_with_a_milestoning_scheme_keeps_it(self, tmp_path):
        join = next(pm for pm in load(self._milestoned_areas(tmp_path, "business_date_range")).mappings[0].property_mappings
                    if pm.property.id == "home").target.property_mappings
        country = next(pm for pm in join if pm.property.id == "country").target
        scheme = country.via[0][1].table.milestoning_scheme
        assert scheme is not None and scheme.name == "business_date_range"
        assert (scheme.business_date_from, scheme.business_date_to) == ("valid_from", "valid_to")

    def test_an_undefined_milestoning_scheme_on_a_link_table_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="'nosuch' is not defined"):
            load(self._milestoned_areas(tmp_path, "nosuch"))


class TestInfinityOfEachAxis:
    """A bitemporal scheme can end its processing and business axes differently."""

    def _mapping(self):
        from datafinder_examples import example_path
        return example_path("bitemporal_infinity_mapping.md")

    def test_the_scheme_reads_an_infinity_for_each_axis(self):
        milestone = load(str(self._mapping())).mappings[0].milestone_mapping
        assert isinstance(milestone, BiTemporalMilestonePropertyMapping)
        assert milestone.processing_infinite_datetime == "9999-12-31 00:00:00"
        assert milestone.business_infinite_datetime is None  # the business end is NULL: no infinity

    def test_each_axis_survives_writing(self, tmp_path):
        mapping = load(str(self._mapping()))
        path = tmp_path / "mapping.md"
        model = self._mapping().parent.parent / "models" / "bitemporal_infinity_model.md"
        save(str(path), "Bitemporal Infinity Mapping", mapping, [str(model)])
        again = load(str(path)).mappings[0].milestone_mapping
        assert isinstance(again, BiTemporalMilestonePropertyMapping)
        assert (again.processing_infinite_datetime, again.business_infinite_datetime) == ("9999-12-31 00:00:00", None)


# --- from test_query_sets.py
# A class can be mapped to several queries, each its own named set, which the mapping puts together as a union and checks.

_MODEL = "sql_queries_model.md"


_COLUMNS = """| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | legalName   |
"""


def _query(name, heading_options, sql="SELECT id, name FROM big_firms", columns=_COLUMNS, cls="Firm"):
    return f"""#### Query: {name} → {cls}{heading_options}

```sql
{sql}
```

{columns}
"""


_DEFAULT = _query("BIG", " (set: big)") + "\n" + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms")


def _mapping(tmp_path, queries=_DEFAULT, extra_tables=""):
    from datafinder_examples import example_path
    text = f"""# Sets

## Model: {example_path(_MODEL)}

## DataStore: db (Database)

### Schema: org

#### Table: big_firms

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        |             |
| name   | VARCHAR |     | Y        |             |
| region | VARCHAR |     | Y        |             |
| from_z | DATE    |     | Y        |             |
| thru_z | DATE    |     | Y        |             |

#### Table: small_firms

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        |             |
| name   | VARCHAR |     | Y        |             |
| from_z | DATE    |     | Y        |             |
| thru_z | DATE    |     | Y        |             |

#### Table: regions

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        |             |
| name   | VARCHAR |     | Y        |             |

{extra_tables}
{queries}
"""
    path = tmp_path / "mapping.md"
    path.write_text(text)
    return path


def _firm(mapping) -> RelationalUnionMapping:
    firm = next(r for r in mapping.mappings if r.clazz.name == "Firm")
    assert isinstance(firm, RelationalUnionMapping)
    return firm


def test_the_sets_of_a_class_are_one_class_mapping_that_keeps_its_sets(tmp_path):
    firm = _firm(load(str(_mapping(tmp_path))))
    assert [s.id for s in firm.sets] == ["big", "small"]
    assert firm.id == "Firm"  # the union has the id of its class, and its sets their own
    assert [getattr(s.main_relation, "name", None) for s in firm.sets] == ["BIG", "SMALL"]


def test_the_union_is_a_union_mapping_that_holds_its_sets_and_a_set_is_an_ordinary_class_mapping(tmp_path):
    """The union holds its sets, each with an id; a set knows nothing of the union."""
    from model.mapping import UnionMapping
    from model.relational import TableAlias, UnionOperation
    firm = _firm(load(str(_mapping(tmp_path))))
    assert isinstance(firm, UnionMapping) and isinstance(firm, RelationalClassMapping) and isinstance(firm.main_relation, TableAlias) and isinstance(firm.main_relation.relation, UnionOperation)
    assert all(isinstance(each, RelationalClassMapping) and not isinstance(each, UnionMapping) for each in firm.sets)
    assert not any(hasattr(each, "sets") or hasattr(each, "union") for each in firm.sets)
    assert [each.id for each in firm.sets] == ["big", "small"]


def test_the_union_of_the_sets_is_one_query_with_the_number_of_the_set_each_row_came_from(tmp_path):
    from model.relational import TableAlias, UnionOperation
    firm = _firm(load(str(_mapping(tmp_path))))
    union = firm.main_relation
    assert isinstance(union, TableAlias) and isinstance(union.relation, UnionOperation) and union.relation.all
    assert [getattr(c, "name", None) for c in union.columns] == ["id", "name", "_set"]
    assert [pm.target.name for pm in firm.property_mappings] == ["id", "name"]
    assert all(pm.target.table is union for pm in firm.property_mappings)


@pytest.mark.parametrize("queries,message", [
    # the same set name twice, of one class and of two
    (_query("BIG", " (set: s)") + _query("SMALL", " (set: s)", "SELECT id, name FROM small_firms"), "the set 's' is already the name of a set"),
    (_query("BIG", " (set: s)") + _query("OTHER", " (set: S)", cls="Person"), "the set 'S' is already the name of a set"),
    # the same query name twice, or a table's name
    (_query("BIG", " (set: a)") + _query("BIG", " (set: b)", "SELECT id, name FROM small_firms"), "the query 'BIG' is already the name of a query"),
    (_query("big_firms", " (set: a)") + _query("SMALL", " (set: b)", "SELECT id, name FROM small_firms"), "'big_firms' is already the name of a table"),
    # a name that is not an identifier
    (_query("BIG", " (set: two words)") + _query("SMALL", " (set: b)", "SELECT id, name FROM small_firms"), "is not a name"),
    # several queries of a class, and one has no set
    (_query("BIG", " (set: a)") + _query("SMALL", "", "SELECT id, name FROM small_firms"), "Firm is mapped to several queries: each needs a set"),
    (_query("BIG", "") + _query("SMALL", "", "SELECT id, name FROM small_firms"), "Firm is mapped to several queries: each needs a set"),
    # an option that is not one
    (_query("BIG", " (sett: a)"), "is not a heading option"),
])
def test_names_are_unique_and_every_set_of_a_class_is_named(tmp_path, queries, message):
    with pytest.raises(ValueError, match=message):
        load(str(_mapping(tmp_path, queries)))


def test_a_class_is_not_mapped_to_a_table_and_to_a_query(tmp_path):
    table = """#### Table: firms → Firm

| Column | Type | Key | Nullable | Property ID |
|--------|------|-----|----------|-------------|
| id     | INT  | PK  | N        | id          |

"""
    with pytest.raises(ValueError, match="Firm is mapped to a table and to a query"):
        load(str(_mapping(tmp_path, table + _query("BIG", " (set: a)"))))


def test_the_sets_must_give_the_same_columns(tmp_path):
    other = _query("SMALL", " (set: small)", "SELECT id, name AS label FROM small_firms", columns=_COLUMNS.replace("| name   |", "| label  |"))
    with pytest.raises(ValueError, match=r"the sets 'big' and 'small' of Firm give different columns: \['id', 'name'\] and \['id', 'label'\]"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: big)") + other)))


def test_the_sets_must_map_the_same_properties_to_the_same_columns(tmp_path):
    swapped = _COLUMNS.replace("| legalName   |", "|             |").replace("| id          |", "| legalName   |")
    other = _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms", columns=swapped)
    with pytest.raises(ValueError, match="the sets 'big' and 'small' of Firm map the columns to different properties"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: big)") + other)))


def test_the_sets_must_give_the_same_types(tmp_path):
    other = _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms", columns=_COLUMNS.replace("| INT     |", "| VARCHAR |"))
    with pytest.raises(ValueError, match="give different types"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: big)") + other)))


def test_a_set_cannot_give_the_column_that_says_which_set_a_row_came_from(tmp_path):
    cols = _COLUMNS + "| _set   | VARCHAR |     | Y        |             |\n"
    big = _query("BIG", " (set: big)", "SELECT id, name, 'x' AS _set FROM big_firms", columns=cols)
    small = _query("SMALL", " (set: small)", "SELECT id, name, 'x' AS _set FROM small_firms", columns=cols)
    with pytest.raises(ValueError, match="_set is the column that says which set a row came from"):
        load(str(_mapping(tmp_path, big + small)))


def test_every_set_of_a_class_says_its_key(tmp_path):
    keyless = _COLUMNS.replace("| PK  |", "|     |")
    with pytest.raises(ValueError, match="the set 'big' of Firm has no key column"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: big)", columns=keyless) + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms"))))


def test_a_set_has_the_key_of_its_table(tmp_path):
    """Selecting name and not the table's key: two rows of the set can look the same, so the rows of the union cannot be told apart."""
    cols = "| Column | Type    | Key | Nullable | Property ID |\n|---|---|---|---|---|\n| name | VARCHAR | PK | N | legalName |\n"
    big = _query("BIG", " (set: big)", "SELECT name FROM big_firms", columns=cols)
    small = _query("SMALL", " (set: small)", "SELECT name FROM small_firms", columns=cols)
    with pytest.raises(ValueError, match=r"the set 'big' of Firm does not select the key of big_firms \(id\)"):
        load(str(_mapping(tmp_path, big + small)))


def test_a_set_can_give_the_key_of_its_table_under_another_name(tmp_path):
    """The key is the column of the table, wherever the query names it: ``id AS firm_id`` selects the key."""
    cols = "| Column | Type    | Key | Nullable | Property ID |\n|---|---|---|---|---|\n| firm_id | INT | PK | N | id |\n| name | VARCHAR |  | Y | legalName |\n"
    big = _query("BIG", " (set: big)", "SELECT id AS firm_id, name FROM big_firms", columns=cols)
    small = _query("SMALL", " (set: small)", "SELECT id AS firm_id, name FROM small_firms", columns=cols)
    assert [s.id for s in _firm(load(str(_mapping(tmp_path, big + small)))).sets] == ["big", "small"]


def test_a_set_that_gives_the_key_of_its_table_under_another_name_must_mark_it_as_its_key(tmp_path):
    cols = "| Column | Type    | Key | Nullable | Property ID |\n|---|---|---|---|---|\n| firm_id | INT | PK | N | id |\n| name | VARCHAR |  | Y | legalName |\n"
    unmarked = "| Column | Type    | Key | Nullable | Property ID |\n|---|---|---|---|---|\n| firm_id | INT |  | N | id |\n| name | VARCHAR | PK | Y | legalName |\n"
    big = _query("BIG", " (set: big)", "SELECT id AS firm_id, name FROM big_firms", columns=unmarked)
    small = _query("SMALL", " (set: small)", "SELECT id AS firm_id, name FROM small_firms", columns=cols)
    with pytest.raises(ValueError, match="does not select the key"):
        load(str(_mapping(tmp_path, big + small)))


def test_a_join_in_a_set_is_to_the_key_of_what_it_joins(tmp_path):
    """Joined on the region's name, a firm can match several regions: its row repeats, and so does its key."""
    sql = "SELECT b.id, b.name FROM big_firms b INNER JOIN regions r ON r.name = b.region"
    with pytest.raises(ValueError, match=r"the set 'big' of Firm joins regions on columns that are not its key \(id\)"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: big)", sql) + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms"))))


def test_a_join_on_the_key_of_what_it_joins_keeps_the_key(tmp_path):
    sql = "SELECT b.id, b.name FROM big_firms b INNER JOIN regions r ON r.id = b.id"
    load(str(_mapping(tmp_path, _query("BIG", " (set: big)", sql) + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms"))))


def test_a_distinct_set_has_every_column_as_its_key_and_a_grouped_set_the_group_by_as_its_key(tmp_path):
    both = _COLUMNS.replace("|     | Y        | legalName", "| PK  | N        | legalName")
    big = _query("BIG", " (set: big)", "SELECT DISTINCT id, name FROM big_firms", columns=both)
    small = _query("SMALL", " (set: small)", "SELECT DISTINCT id, name FROM small_firms", columns=both)
    load(str(_mapping(tmp_path, big + small)))
    grouped = _query("BIG", " (set: big)", "SELECT id, MAX(name) AS name FROM big_firms GROUP BY id")
    load(str(_mapping(tmp_path, grouped + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms"))))  # the group by is the key
    by_name = _query("BIG", " (set: big)", "SELECT name, MAX(id) AS id FROM big_firms GROUP BY name",
                     columns=_COLUMNS)
    with pytest.raises(ValueError, match=r"the set 'big' of Firm is grouped by \['name'\] but its key is \['id'\]"):
        load(str(_mapping(tmp_path, by_name + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms"))))


def test_the_sets_survive_writing(tmp_path):
    first = load(str(_mapping(tmp_path)))
    path = tmp_path / "written.md"
    from datafinder_examples import example_path
    save(str(path), "Sets", first, [str(example_path(_MODEL))])
    text = path.read_text()
    assert "(set: big)" in text and "(set: small)" in text and "UNION" not in text
    again = _firm(load(str(path)))
    assert [s.id for s in again.sets] == ["big", "small"]


_PEOPLE_TABLES = """#### Table: people

| Column  | Type | Key | Nullable | Property ID |
|---------|------|-----|----------|-------------|
| id      | INT  | PK  | N        | id          |
| name    | VARCHAR |  | Y        | firstName   |
| age     | INT  |     | Y        | age         |
| firm_id | INT  |     | Y        |             |

"""


_PERSON_COLUMNS = """| Column  | Type    | Key | Nullable | Property ID |
|---------|---------|-----|----------|-------------|
| id      | INT     | PK  | N        | id          |
| name    | VARCHAR |     | Y        | firstName   |
| age     | INT     |     | Y        | age         |
| firm_id | INT     |     | Y        |             |
"""


_PERSON_SETS = (_query("STAFF_Q", " (set: staff)", "SELECT id, name, age, firm_id FROM staff", _PERSON_COLUMNS, "Person")
                + _query("CONTRACTORS_Q", " (set: contractors)", "SELECT id, name, age, firm_id FROM contractors", _PERSON_COLUMNS, "Person"))


_PERSON_TABLES = "".join(f"""#### Table: {t}

| Column  | Type | Key | Nullable | Property ID |
|---------|------|-----|----------|-------------|
| id      | INT  | PK  | N        |             |
| name    | VARCHAR |  | Y        |             |
| age     | INT  |     | Y        |             |
| firm_id | INT  |     | Y        |             |

""" for t in ("staff", "contractors"))


def _assoc(options, source_column="id", target="people", target_column="firm_id"):
    return f"""#### Association: FirmPerson{options}

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| {source_column} | {target} | {target_column} |

"""


def _employees(mapping) -> list[NavigationPropertyMapping]:
    """The property mappings of Firm.employees: one for each pair of sets."""
    pms = [pm for pm in _firm(mapping).property_mappings if pm.property.id == "employees"]
    navigations = [pm for pm in pms if isinstance(pm, NavigationPropertyMapping)]
    assert len(navigations) == len(pms)
    return navigations


def test_an_association_from_a_class_of_sets_is_a_property_mapping_for_each_pair_of_sets_and_each_has_its_own_plain_join(tmp_path):
    mapping = load(str(_mapping(tmp_path, _DEFAULT + _PEOPLE_TABLES.replace("#### Table: people", "#### Table: people → Person") + _assoc(" (source set: big)")
                                + _assoc(" (source set: small)"))))
    big, small = _employees(mapping)
    assert [(pm.source_set_id, pm.target_set_id) for pm in (big, small)] == [("big", "Person"), ("small", "Person")]  # a class that is not a union is reached as itself
    assert big.target is not small.target and big.target.condition is None and small.target.condition is None


def test_the_pairs_of_one_navigation_are_merged_for_the_finder_into_one_join_on_the_sets_of_the_pairs(tmp_path):
    from model.query_sets import merge_set_navigations
    from model.relational import ComparisonOperation, LogicalOperation, LogicalOperator
    text = _DEFAULT + _PERSON_TABLES + _PERSON_SETS + _assoc(" (source set: big, target set: staff)", target="STAFF_Q") + \
        _assoc(" (source set: small, target set: contractors)", target="CONTRACTORS_Q")
    merged = [pm for pm in merge_set_navigations(_firm(load(str(_mapping(tmp_path, text))))) if pm.property.id == "employees"]
    assert len(merged) == 1
    condition = merged[0].target.condition
    assert isinstance(condition, LogicalOperation) and condition.operator == LogicalOperator.OR
    first = condition.left
    assert isinstance(first, LogicalOperation) and first.operator == LogicalOperator.AND
    assert isinstance(first.left, ComparisonOperation) and getattr(first.left.right, "value", None) == "big"


def test_pairs_that_join_on_different_columns_are_read_but_the_finder_joins_on_one_pair_of_columns(tmp_path):
    from model.query_sets import merge_set_navigations
    text = _DEFAULT + _PEOPLE_TABLES.replace("#### Table: people", "#### Table: people → Person") + _assoc(" (source set: big)") \
        + _assoc(" (source set: small)", source_column="name")
    firm = _firm(load(str(_mapping(tmp_path, text))))
    assert len(_employees(load(str(_mapping(tmp_path, text))))) == 2
    with pytest.raises(ValueError, match="the pairs of sets of the navigation employees of Firm join on different columns"):
        merge_set_navigations(firm)


@pytest.mark.parametrize("assoc,message", [
    (_assoc(""), "Firm has sets: the association FirmPerson must say its source set"),
    (_assoc(" (source set: nope)"), "'nope' is not a set of Firm"),
    (_assoc(" (source set: big, target set: staff)"), "Person has no sets: 'staff' is not one"),
    (_assoc(" (source set: big)") + _assoc(" (source set: big)"), r"the sets \(big\) of FirmPerson are given twice"),
    (_assoc(" (target set: big)"), "Firm has sets: the association FirmPerson must say its source set"),
])
def test_an_association_of_sets_is_refused_unless_it_names_real_sets_once_each(tmp_path, assoc, message):
    text = _DEFAULT + _PEOPLE_TABLES.replace("#### Table: people", "#### Table: people → Person") + assoc
    with pytest.raises(ValueError, match=message):
        load(str(_mapping(tmp_path, text)))


def test_an_association_that_joins_to_the_set_of_a_class_must_name_the_sets(tmp_path):
    text = _DEFAULT + _PERSON_TABLES + _PERSON_SETS + _assoc(" (source set: big)", target="STAFF_Q")
    with pytest.raises(ValueError, match="Person has sets: the association FirmPerson must say its target set"):
        load(str(_mapping(tmp_path, text)))


def test_the_target_table_of_a_set_is_the_query_of_that_set(tmp_path):
    text = _DEFAULT + _PERSON_TABLES + _PERSON_SETS + _assoc(" (source set: big, target set: staff)", target="CONTRACTORS_Q")
    with pytest.raises(ValueError, match="the target set 'staff' of FirmPerson is the query STAFF_Q, not CONTRACTORS_Q"):
        load(str(_mapping(tmp_path, text)))


def test_the_sets_of_an_association_survive_writing(tmp_path):
    from datafinder_examples import example_path
    text = _DEFAULT + _PERSON_TABLES + _PERSON_SETS + _assoc(" (source set: big, target set: staff)", target="STAFF_Q") + \
        _assoc(" (source set: small, target set: contractors)", target="CONTRACTORS_Q")
    path = tmp_path / "written.md"
    save(str(path), "Sets", load(str(_mapping(tmp_path, text))), [str(example_path(_MODEL))])
    written = path.read_text()
    assert "#### Association: FirmPerson (source set: big, target set: staff)" in written
    assert "#### Association: FirmPerson (source set: small, target set: contractors)" in written
    assert [(pm.source_set_id, pm.target_set_id) for pm in _employees(load(str(path)))] == [("big", "staff"), ("small", "contractors")]


def test_the_sets_must_have_the_same_milestoning(tmp_path):
    scheme = """| Scheme              | processing_start | processing_end | business_date | business_date_from | business_date_to | infinite_datetime |
|---------------------|------------------|----------------|---------------|--------------------|------------------|-------------------|
| business_date_range |                  |                |               | from_z             | thru_z           | 9999-12-31        |

"""
    dated = _COLUMNS + "| from_z | DATE    |     | Y        | businessFrom |\n| thru_z | DATE    |     | Y        | businessThru |\n"
    text = _mapping(tmp_path, _query("BIG", " (set: big, milestoning: business_date_range)", "SELECT id, name, from_z, thru_z FROM big_firms", dated)
                    + _query("SMALL", " (set: small)", "SELECT id, name, from_z, thru_z FROM small_firms",
                                      _COLUMNS + "| from_z | DATE    |     | Y        |              |\n| thru_z | DATE    |     | Y        |              |\n"))
    text.write_text(text.read_text().replace("### Schema: org", scheme + "### Schema: org", 1))
    with pytest.raises(ValueError, match="the sets 'big' and 'small' of Firm have different milestoning"):
        load(str(text))


def test_a_property_mapping_starts_from_the_id_of_what_holds_it(tmp_path):
    firm = _firm(load(str(_mapping(tmp_path))))
    assert {pm.source_set_id for pm in firm.property_mappings} == {"Firm"}  # the union's own, on the columns of the union
    assert [{pm.source_set_id for pm in each.property_mappings} for each in firm.sets] == [{"big"}, {"small"}]


def test_a_set_cannot_have_the_id_of_another_class_mapping(tmp_path):
    people = _PEOPLE_TABLES.replace("#### Table: people", "#### Table: people → Person")
    with pytest.raises(ValueError, match="the id 'Person' is the id of more than one class mapping"):
        load(str(_mapping(tmp_path, _query("BIG", " (set: Person)") + _query("SMALL", " (set: small)", "SELECT id, name FROM small_firms") + people)))


def test_a_property_of_a_set_that_is_not_a_column_is_refused_and_not_dropped_from_the_union(tmp_path):
    """The properties of a union are its columns: a set with another kind of mapping would lose it silently."""
    from model.query_sets import union_of_sets
    from model.relational_mapping import RelationalPropertyMapping
    firm = _firm(load(str(_mapping(tmp_path))))
    sets = [firm.sets[0], firm.sets[1]]
    cast(list, sets[0].property_mappings).append(RelationalPropertyMapping(firm.clazz.properties["legalName"], object(), "big"))  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="the set 'big' of Firm maps legalName to something other than a column"):
        union_of_sets("Firm", sets)


def _embedded_text(tmp_path, change=None):
    from datafinder_examples import example_path
    text = open(example_path("sql_query_sets_embedded_mapping.md")).read().replace("## Model: ../models/sql_query_sets_embedded_model.md",
                                                                                   f"## Model: {example_path('sql_query_sets_embedded_model.md')}")
    path = tmp_path / "embedded.md"
    path.write_text(change(text) if change else text)
    return path


def _application(mapping) -> RelationalUnionMapping:
    application = next(r for r in mapping.mappings if r.clazz.name == "Application")
    assert isinstance(application, RelationalUnionMapping)
    return application


def test_each_set_has_its_own_embedded_objects_and_the_union_has_them_on_its_columns(tmp_path):
    from model.relational import Column
    from model.relational_mapping import RelationalEmbeddedSetMapping, RelationalNavigationPropertyMapping
    application = _application(load(str(_embedded_text(tmp_path))))

    def embedded(holder):
        return {pm.property.id: pm.target for pm in holder.property_mappings if isinstance(pm.target, RelationalEmbeddedSetMapping)}

    for each in application.sets:
        assert sorted(embedded(each)) == ["applicant", "firm"]
        assert embedded(each)["applicant"].id == f"{each.id}_applicant"
    on_union = embedded(application)
    assert sorted(on_union) == ["applicant", "firm"] and on_union["applicant"].id == "Application_applicant"
    leaves = {pm.property.id: pm.target for pm in on_union["applicant"].property_mappings if isinstance(pm.target, Column)}
    assert sorted(leaves) == ["firstName", "nickName"] and {getattr(c.owner, "name", None) for c in leaves.values()} == {"APPLICATION_SETS"}
    nested = next(pm for pm in on_union["applicant"].property_mappings if isinstance(pm, RelationalNavigationPropertyMapping))
    assert isinstance(nested.target, RelationalEmbeddedSetMapping) and nested.target.id == "Application_applicant_address"
    assert [pm.target.name for pm in nested.target.property_mappings if isinstance(pm.target, Column)] == ["applicant_home"]


def test_the_sets_must_embed_the_same_objects_from_the_same_columns(tmp_path):
    def change(text):
        first, second = text.split("#### Query: AGENCY_TWO")
        return first + "#### Query: AGENCY_TWO" + second.replace("| applicant_nick_name  | VARCHAR |     | Y        | applicant.nickName      |",
                                                                  "| applicant_nick_name  | VARCHAR |     | Y        | applicant.firstName     |", 1)
    with pytest.raises(ValueError, match="map the columns to different properties of the objects embedded in their rows"):
        load(str(_embedded_text(tmp_path, change)))


def test_a_set_that_leaves_out_an_embedded_property_is_refused(tmp_path):
    def change(text):
        first, second = text.split("#### Query: AGENCY_TWO")
        return first + "#### Query: AGENCY_TWO" + second.replace("applicant.address.name", "", 1)
    with pytest.raises(ValueError, match="different properties of the objects embedded|different properties"):
        load(str(_embedded_text(tmp_path, change)))


def test_the_embedded_objects_of_the_sets_survive_writing(tmp_path):
    from datafinder_examples import example_path
    from model.relational import Column
    first = load(str(_embedded_text(tmp_path)))
    path = tmp_path / "written.md"
    save(str(path), "Embedded", first, [str(example_path("sql_query_sets_embedded_model.md"))])
    assert "applicant.address.name" in path.read_text() and "firm.legalName" in path.read_text()
    again = _application(load(str(path)))
    assert [s.id for s in again.sets] == ["agency_one", "agency_two"]
    assert sorted(pm.property.id for pm in again.property_mappings if not isinstance(pm.target, Column)) == ["applicant", "firm"]


def test_an_object_embedded_in_a_set_that_reaches_another_table_is_refused(tmp_path):
    from model.query_sets import union_of_sets
    from model.relational_mapping import Join, RelationalEmbeddedSetMapping, RelationalNavigationPropertyMapping
    application = _application(load(str(_embedded_text(tmp_path))))
    first = application.sets[0]
    embedded = next(pm for pm in first.property_mappings if isinstance(pm.target, RelationalEmbeddedSetMapping)).target
    assert isinstance(embedded, RelationalEmbeddedSetMapping)
    column = next(pm.target for pm in embedded.property_mappings if not isinstance(pm.target, RelationalEmbeddedSetMapping))
    embedded.property_mappings.append(RelationalNavigationPropertyMapping(embedded.property_mappings[0].property, Join(column, column), embedded.id, "Address"))
    with pytest.raises(ValueError, match="of an embedded object to something other than a column"):
        union_of_sets("Application", list(application.sets))


# --- from test_schema_milestoning.py
# A milestoning scheme can be defined in a Schema section, which its tables use before the data store's.

def _mapping_schema_milestoning():
    return load(str(example_path("schema_milestoning_mapping.md")))


def _milestone(mapping, class_name):
    found = next(m for m in mapping.mappings if m.clazz.name == class_name).milestone_mapping
    assert isinstance(found, BiTemporalMilestonePropertyMapping)
    return found


def test_a_table_uses_the_scheme_of_its_schema_before_the_data_stores():
    quote = _milestone(_mapping_schema_milestoning(), "Quote")
    assert quote._in.target.name == "recorded_from" and quote._date_from.target.name == "valid_from"
    assert (quote.processing_infinite_datetime, quote.business_infinite_datetime) == (None, "9999-12-31")


def test_a_table_of_a_schema_with_no_scheme_of_that_name_uses_the_data_stores():
    rate = _milestone(_mapping_schema_milestoning(), "Rate")
    assert rate._in.target.name == "in_z" and rate._date_from.target.name == "from_z"
    assert (rate.processing_infinite_datetime, rate.business_infinite_datetime) == ("9999-12-31 00:00:00", None)


def test_the_schemes_of_each_scope_are_kept_where_they_are_defined():
    from model.relational import Schema
    datastore = _mapping_schema_milestoning().mappings[0].property_mappings[0].target.table.schema.datastore
    schemas = {each.name: each for each in datastore.schemas}
    assert [s.name for s in datastore.milestoning_schemes] == ["bitemporal"]
    assert [s.name for s in schemas["mkt"].milestoning_schemes] == ["bitemporal"]
    assert schemas["ref"].milestoning_schemes == []
    assert datastore.milestoning_scheme_named("bitemporal", schemas["mkt"]) is schemas["mkt"].milestoning_schemes[0]
    assert datastore.milestoning_scheme_named("bitemporal", schemas["ref"]) is datastore.milestoning_schemes[0]
    assert datastore.milestoning_scheme_named("bitemporal") is datastore.milestoning_schemes[0]
    assert datastore.milestoning_scheme_named("nosuch", schemas["mkt"]) is None
    assert isinstance(schemas["mkt"], Schema)


def test_each_scope_survives_writing(tmp_path):
    path = tmp_path / "mapping.md"
    save(str(path), "Schema Milestoning Mapping", _mapping_schema_milestoning(), [str(example_path("schema_milestoning_model.md"))])
    text = path.read_text()
    assert text.count("| bitemporal ") == 2  # one in the data store, one in the schema that has its own
    again = load(str(path))
    assert _milestone(again, "Quote")._in.target.name == "recorded_from"
    assert _milestone(again, "Rate")._in.target.name == "in_z"


def test_a_scheme_defined_twice_in_one_scope_is_refused(tmp_path):
    source = example_path("schema_milestoning_mapping.md").read_text()
    row = "| bitemporal | recorded_from    | recorded_to    |               | valid_from         | valid_to         |                              | 9999-12-31                 |"
    assert row in source
    path = tmp_path / "mapping.md"
    path.write_text(source.replace(row, row + "\n" + row).replace("## Model: ../models/schema_milestoning_model.md",
                                                                  f"## Model: {example_path('schema_milestoning_model.md')}"))
    with pytest.raises(ValueError, match="Schema 'mkt': the milestoning scheme 'bitemporal' is defined twice"):
        load(str(path))


def test_the_json_export_has_the_schemes_of_each_schema():
    path = example_path("schema_milestoning_mapping.md")
    exported = export_json.export_mapping(str(path), path.name, str(path.parent))
    schemas = {schema["name"]: schema for schema in exported["schemas"]}
    assert [m["name"] for m in exported["dataStore"]["milestoningSchemes"]] == ["bitemporal"]
    assert [(m["name"], m["processingStart"], m["businessInfiniteDatetime"]) for m in schemas["mkt"]["milestoningSchemes"]] == [
        ("bitemporal", "recorded_from", "9999-12-31")]
    assert schemas["ref"]["milestoningSchemes"] == []


def test_a_scheme_that_is_not_one_of_the_supported_milestonings_is_refused(tmp_path):
    source = example_path("schema_milestoning_mapping.md").read_text()
    row = "| bitemporal | recorded_from    | recorded_to    |               | valid_from         | valid_to         |                              | 9999-12-31                 |"
    assert row in source
    odd = "| odd        | recorded_from    |                |               | valid_from         |                  |                              |                            |"
    path = tmp_path / "mapping.md"
    path.write_text(source.replace(row, row + "\n" + odd).replace("## Model: ../models/schema_milestoning_model.md",
                                                                  f"## Model: {example_path('schema_milestoning_model.md')}"))
    with pytest.raises(ValueError, match="Schema 'mkt': milestoning scheme 'odd': a processing range has both processing_start and processing_end"):
        load(str(path))


# --- from test_sql_queries.py
# A Query section of a mapping is read as SQL, checked against the tables and the columns it lists, and written back.

def _mapping_sql_queries(tmp_path, query_sql, table_columns="| firm_id   | INT     | PK  | N        | id          |\n| firm_name | VARCHAR |     | Y        | legalName   |",
             query_name="FIRM_QUERY"):
    from datafinder_examples import example_path
    text = f"""# Queries

## Model: {example_path(_MODEL)}

## DataStore: db (Database)

### Schema: org

#### Table: people → Person

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|-------------|
| person_id  | INT     | PK  | N        | id          |
| first_name | VARCHAR |     | Y        | firstName   |
| firm_id    | INT     |     | Y        |             |
| firm_name  | VARCHAR |     | Y        |             |

#### Query: {query_name} → Firm

```sql
{query_sql}
```

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
{table_columns}
"""
    path = tmp_path / "mapping.md"
    path.write_text(text)
    return path


def _alias(mapping, class_name):
    rcm = next(r for r in mapping.mappings if r.clazz.name == class_name)
    return rcm.property_mappings[0].target.table


def test_a_query_is_read_into_a_table_alias_that_knows_its_sql(tmp_path):
    from model.relational import Column, QuerySpecification, Table, TableAlias
    alias = _alias(load(str(_mapping_sql_queries(tmp_path, "SELECT DISTINCT firm_id, firm_name FROM people"))), "Firm")
    assert isinstance(alias, TableAlias) and alias.name == "FIRM_QUERY"
    assert isinstance(alias.relation, QuerySpecification) and alias.relation.distinct
    assert alias.sql == "SELECT DISTINCT firm_id, firm_name FROM people"
    assert [r.name for r in alias.reads] == ["people"] and isinstance(alias.reads[0], Table)
    columns = [c for c in alias.columns if isinstance(c, Column)]
    assert len(columns) == len(alias.columns)
    assert [(c.name, c.type, c.primary_key) for c in columns] == [("firm_id", "INT", True), ("firm_name", "VARCHAR", False)]
    assert all(c.owner is alias and c.table is alias for c in columns)


def test_a_query_is_in_the_data_stores_queries_and_in_no_schema(tmp_path):
    from mapping_markdown.markdown_mapping import _build_repository_from_content, _md_parser
    from markdown_it.tree import SyntaxTreeNode
    repo = _build_repository_from_content(SyntaxTreeNode(_md_parser.parse(_mapping_sql_queries(tmp_path, "SELECT DISTINCT firm_id, firm_name FROM people").read_text())).children)
    assert repo is not None
    assert [q.name for q in repo.queries] == ["FIRM_QUERY"]
    assert [t.name for t in repo.schemas[0].tables] == ["people"]


def test_a_query_survives_writing(tmp_path):
    mapping = load(str(_mapping_sql_queries(tmp_path, "SELECT DISTINCT firm_id, firm_name FROM people")))
    from datafinder_examples import example_path
    path = tmp_path / "again.md"
    save(str(path), "Queries", mapping, [str(example_path(_MODEL))])
    text = path.read_text()
    assert "#### Query: FIRM_QUERY → Firm" in text and "```sql" in text and "### Queries" in text
    assert _alias(load(str(path)), "Firm").sql == "SELECT DISTINCT firm_id, firm_name FROM people"


@pytest.mark.parametrize("sql,message", [
    ("SELECT DISTINCT firm_id, firm_name FROM nowhere", "is not one of the tables there are"),
    ("SELECT DISTINCT firm_id, nope FROM people", "no table of the query has a column 'nope'"),
    ("SELEC firm_id FROM people", "cannot be read as postgres SQL"),
    ("SELECT firm_id FROM people", "the SQL gives the columns ['firm_id'] but its section lists"),
    ("SELECT firm_id, firm_name FROM people ORDER BY firm_id", "ORDER is not part of a mapped query"),
])
def test_a_query_that_cannot_be_read_or_does_not_match_its_columns_is_refused(tmp_path, sql, message):
    with pytest.raises((SqlQueryError, ValueError)) as error:
        load(str(_mapping_sql_queries(tmp_path, sql)))
    assert message in str(error.value)


def test_a_query_needs_its_sql_in_a_sql_block(tmp_path):
    path = _mapping_sql_queries(tmp_path, "X")
    path.write_text(path.read_text().replace("```sql\nX\n```", "SELECT 1"))
    with pytest.raises(ValueError, match="needs its SQL in a fenced"):
        load(str(path))


def test_every_query_of_the_example_mapping_survives_writing(tmp_path):
    from datafinder_examples import example_path

    def queries(mapping):
        return {r.clazz.name: r.property_mappings[0].target.table.sql
                for r in mapping.mappings if getattr(r.property_mappings[0].target.table, "sql", None)}

    mapping = load(str(example_path("sql_queries_mapping.md")))
    path = tmp_path / "again.md"
    save(str(path), "SQL Queries Mapping", mapping, [str(example_path(_MODEL))])
    again = load(str(path))
    assert queries(again) == queries(mapping)
    assert set(queries(mapping)) == {"Firm", "Position", "FirmXPerson", "Tag", "FirmSize", "Shout", "Rate", "Quote", "Unit"}


def test_a_query_is_milestoned_by_the_columns_its_sql_gives_and_the_scheme_survives_writing(tmp_path):
    from datafinder_examples import example_path
    from model.milestoning import BiTemporalColumns, BusinessDateRangeColumns  # noqa: F401
    mapping = load(str(example_path("sql_queries_mapping.md")))
    rate, quote = _alias(mapping, "Rate"), _alias(mapping, "Quote")
    assert rate.milestoning_scheme is not None and rate.milestoning_scheme.name == "business_date_range"
    assert quote.milestoning_scheme is not None and quote.milestoning_scheme.name == "bitemporal"
    assert quote.milestoning_scheme.processing_infinite_datetime == "9999-12-31 00:00:00"
    assert quote.milestoning_scheme.business_infinite_datetime == "9999-12-31"
    path = tmp_path / "again.md"
    save(str(path), "SQL Queries Mapping", mapping, [str(example_path(_MODEL))])
    text = path.read_text()
    assert "#### Query: RATE_QUERY → Rate (milestoning: business_date_range)" in text
    assert "#### Query: QUOTE_QUERY → Quote (milestoning: bitemporal)" in text
    again = load(str(path))
    assert _alias(again, "Quote").milestoning_scheme.name == "bitemporal"
    # the scheme's columns are columns of the query, which the section lists
    assert {c.name for c in rate.columns} >= {"from_z", "thru_z"}


# --- from test_table_milestoning.py
# A table can map columns to the ids of the parts of milestoning (validFrom, businessFrom, ...) in place of its scheme's, and give its own infinities.

_Milestone = TypeVar("_Milestone")


_MAPPING = "table_milestoning_mapping.md"


_MODEL_table_milestoning = "table_milestoning_model.md"


def _mapping_table_milestoning():
    return load(str(example_path(_MAPPING)))


def _mapping_of(source: str, tmp_path: Path):
    path = tmp_path / "mapping.md"
    path.write_text(source.replace(f"## Model: ../models/{_MODEL_table_milestoning}", f"## Model: {example_path(_MODEL_table_milestoning)}"))
    return load(str(path))


def _source() -> str:
    return example_path(_MAPPING).read_text()


def _milestone_table_milestoning(mapping, class_name: str, kind: type[_Milestone]) -> _Milestone:
    found = next(m for m in mapping.mappings if m.clazz.name == class_name).milestone_mapping
    assert isinstance(found, kind), found
    return found


def test_a_table_that_overrides_nothing_has_its_scheme():
    quote = _milestone_table_milestoning(_mapping_table_milestoning(), "Quote", BiTemporalMilestonePropertyMapping)
    assert (quote._in.target.name, quote._out.target.name) == ("in_z", "out_z")
    assert (quote._date_from.target.name, quote._date_to.target.name) == ("from_z", "thru_z")
    assert (quote.processing_infinite_datetime, quote.business_infinite_datetime) == ("9999-12-31 00:00:00", None)


def test_a_table_has_the_business_range_it_maps_and_the_processing_of_its_scheme():
    rate = _milestone_table_milestoning(_mapping_table_milestoning(), "Rate", BiTemporalMilestonePropertyMapping)
    assert (rate._in.target.name, rate._out.target.name) == ("in_z", "out_z")
    assert (rate._date_from.target.name, rate._date_to.target.name) == ("valid_from", "valid_to")


def test_a_business_date_replaces_the_business_range_of_the_scheme():
    fee = _milestone_table_milestoning(_mapping_table_milestoning(), "Fee", BusinessDateAndProcessingMilestonePropertyMapping)
    assert fee._date.target.name == "fee_date"
    assert (fee._in.target.name, fee._out.target.name) == ("in_z", "out_z")
    assert fee.processing_infinite_datetime == "9999-12-31 00:00:00"


def test_a_heading_gives_the_infinity_of_an_axis_in_place_of_the_schemes():
    rate = _milestone_table_milestoning(_mapping_table_milestoning(), "Rate", BiTemporalMilestonePropertyMapping)
    assert (rate.processing_infinite_datetime, rate.business_infinite_datetime) == ("9999-12-31 00:00:00", "9999-12-31")


def test_a_heading_infinity_of_null_is_a_null_end(tmp_path):
    source = _source().replace("(milestoning: bitemporal, business_infinity: 9999-12-31)", "(milestoning: bitemporal, processing_infinity: null)")
    rate = _milestone_table_milestoning(_mapping_of(source, tmp_path), "Rate", BiTemporalMilestonePropertyMapping)
    assert (rate.processing_infinite_datetime, rate.business_infinite_datetime) == (None, None)


def test_a_single_column_of_a_dimension_can_be_overridden(tmp_path):
    source = _source().replace("| out_z      | TIMESTAMP |     | Y        | validTo      |", "| ended_z    | TIMESTAMP |     | Y        | validTo      |")
    rate = _milestone_table_milestoning(_mapping_of(source, tmp_path), "Rate", BiTemporalMilestonePropertyMapping)
    assert (rate._in.target.name, rate._out.target.name) == ("in_z", "ended_z")  # the end only; the start is the scheme's


def test_a_table_that_names_no_scheme_is_milestoned_by_the_columns_it_maps(tmp_path):
    source = _source().replace("#### Table: fees → Fee (milestoning: bitemporal)", "#### Table: fees → Fee (processing_infinity: 9999-01-01 00:00:00)")
    fee = _milestone_table_milestoning(_mapping_of(source, tmp_path), "Fee", BusinessDateAndProcessingMilestonePropertyMapping)
    assert (fee._date.target.name, fee._in.target.name, fee.processing_infinite_datetime) == ("fee_date", "in_z", "9999-01-01 00:00:00")


def test_a_range_needs_both_of_its_ids(tmp_path):
    source = _source().replace("| valid_to   | DATE      |     | Y        | businessThru |\n", "").replace(
        "(milestoning: bitemporal, business_infinity: 9999-12-31)", "(processing_infinity: null)")
    with pytest.raises(ValueError, match="a business range: businessFrom and businessThru are both needed"):
        _mapping_of(source, tmp_path)


def test_a_business_date_and_a_business_range_are_not_both_mapped(tmp_path):
    source = _source().replace("| fee_date | DATE      |     | Y        | businessDate |\n",
                               "| fee_date | DATE      |     | Y        | businessDate |\n| from_z   | DATE      |     | Y        | businessFrom |\n")
    with pytest.raises(ValueError, match="a table has a business date .* or a business range .*, not both"):
        _mapping_of(source, tmp_path)


def test_two_columns_are_not_mapped_to_one_id(tmp_path):
    source = _source().replace("| fee_date | DATE      |     | Y        | businessDate |\n",
                               "| fee_date | DATE      |     | Y        | businessDate |\n| other    | DATE      |     | Y        | businessDate |\n")
    with pytest.raises(ValueError, match="the columns 'fee_date' and 'other' are both mapped to 'businessDate'"):
        _mapping_of(source, tmp_path)


def test_an_infinity_is_not_given_to_a_table_that_is_not_milestoned(tmp_path):
    source = _source().replace("#### Table: fees → Fee (milestoning: bitemporal)", "#### Table: fees → Fee (business_infinity: 9999-12-31)").replace(
        "| in_z     | TIMESTAMP |     | Y        | validFrom    |\n| out_z    | TIMESTAMP |     | Y        | validTo      |\n| fee_date | DATE      |     | Y        | businessDate |\n", "")
    with pytest.raises(ValueError, match="an infinity is given for a table that is not milestoned"):
        _mapping_of(source, tmp_path)


def test_each_table_survives_writing(tmp_path):
    path = tmp_path / "mapping.md"
    save(str(path), "Table Milestoning Mapping", _mapping_table_milestoning(), [str(example_path(_MODEL_table_milestoning))])
    written = path.read_text()
    # a table that overrides names its scheme and says only what is not the scheme's
    assert "→ Quote (milestoning: bitemporal)" in written
    assert "→ Rate (milestoning: bitemporal, business_infinity: 9999-12-31)" in written
    assert "→ Fee (milestoning: bitemporal)" in written
    again = load(str(path))
    rate = _milestone_table_milestoning(again, "Rate", BiTemporalMilestonePropertyMapping)
    fee = _milestone_table_milestoning(again, "Fee", BusinessDateAndProcessingMilestonePropertyMapping)
    assert (rate._date_from.target.name, rate.business_infinite_datetime) == ("valid_from", "9999-12-31")
    assert (fee._date.target.name, fee._in.target.name) == ("fee_date", "in_z")
    assert _milestone_table_milestoning(again, "Quote", BiTemporalMilestonePropertyMapping)._date_from.target.name == "from_z"


def test_the_scheme_a_table_makes_of_its_own_columns_is_one_of_the_supported_milestonings(tmp_path):
    # a snapshot replaces the processing range of the scheme, which still has its business range: a snapshot is a scheme on its own
    source = _source().replace("| in_z       | TIMESTAMP |     | Y        | validFrom    |\n| out_z      | TIMESTAMP |     | Y        | validTo      |\n",
                               "| taken_at   | TIMESTAMP |     | Y        | processingDatetime |\n")
    with pytest.raises(ValueError, match="Table 'rates' → 'Rate': milestoning scheme 'bitemporal' has a processing_datetime, a processing snapshot, "
                                         "which cannot be combined with business_date_from, business_date_to"):
        _mapping_of(source, tmp_path)


# --- from test_draft_mapping.py

def _build_repository_draft_mapping() -> Database:
    repo = Database("finance_db", "duckdb://test.db")
    ref_data = Schema("ref_data", repo)
    trading = Schema("trading", repo)
    Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR")], ref_data)
    Table("price", [("SYM", "VARCHAR"), ("PRICE", "DOUBLE"),
                    ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref_data)
    Table("trades", [("sym", "VARCHAR"), ("price", "DOUBLE"),
                     ("account_id", "INT"), ("in_z", "TIMESTAMP"),
                     ("out_z", "TIMESTAMP")], trading)
    return repo


class TestDraftFromRepository:

    def setup_method(self):
        self.repo = _build_repository_draft_mapping()
        self.draft = draft_from_repository("Finance Draft", self.repo)

    def test_draft_has_title(self):
        assert "# Finance Draft" in self.draft

    def test_draft_has_repository(self):
        assert "## DataStore: finance_db" in self.draft

    def test_draft_has_schemas(self):
        assert "### Schema: ref_data" in self.draft
        assert "### Schema: trading" in self.draft

    def test_draft_table_headings_use_placeholder(self):
        assert "#### Table: account_master → ?" in self.draft
        assert "#### Table: price → ?" in self.draft
        assert "#### Table: trades → ?" in self.draft

    def test_draft_has_column_names(self):
        assert "ID" in self.draft
        assert "ACCT_NAME" in self.draft
        assert "account_id" in self.draft

    def test_draft_has_column_types(self):
        assert "INT" in self.draft
        assert "VARCHAR" in self.draft
        assert "DOUBLE" in self.draft
        assert "TIMESTAMP" in self.draft

    def test_draft_property_column_is_empty(self):
        for line in self.draft.splitlines():
            if "|" in line and "Column" not in line and "---" not in line:
                cells = [c.strip() for c in line.strip().strip("|").split("|")]
                if len(cells) == 3:
                    # last cell is Property — should be blank in draft rows
                    assert cells[2] == ""


class TestDuckDbReader:

    def setup_method(self):
        self.db_file = tempfile.mktemp(suffix=".db")
        conn = duckdb.connect(self.db_file)
        conn.execute("CREATE SCHEMA trading")
        conn.execute("CREATE TABLE trading.trades (sym VARCHAR, price DOUBLE, account_id INT)")
        conn.execute("CREATE SCHEMA ref_data")
        conn.execute("CREATE TABLE ref_data.account_master (id INT, name VARCHAR)")
        conn.close()

    def teardown_method(self):
        if os.path.exists(self.db_file):
            os.unlink(self.db_file)
        wal = self.db_file + ".wal"
        if os.path.exists(wal):
            os.unlink(wal)

    def test_repository_name(self):
        repo = DuckDBCatalogReader(self.db_file, "test_repo").read()
        assert repo.name == "test_repo"

    def test_repository_location(self):
        repo = DuckDBCatalogReader(self.db_file).read()
        assert repo.location == f"duckdb://{self.db_file}"

    def test_schemas_discovered(self):
        repo = DuckDBCatalogReader(self.db_file).read()
        schema_names = {s.name for s in repo.schemas}
        assert "trading" in schema_names
        assert "ref_data" in schema_names

    def test_tables_discovered(self):
        repo = DuckDBCatalogReader(self.db_file).read()
        tables = {t.name for s in repo.schemas for t in s.tables}
        assert "trades" in tables
        assert "account_master" in tables

    def test_columns_discovered(self):
        repo = DuckDBCatalogReader(self.db_file).read()
        trades = next(t for s in repo.schemas for t in s.tables if t.name == "trades")
        col_names = [c.name for c in trades.columns]
        assert col_names == ["sym", "price", "account_id"]

    def test_column_types(self):
        repo = DuckDBCatalogReader(self.db_file).read()
        trades = next(t for s in repo.schemas for t in s.tables if t.name == "trades")
        col_types = {c.name: c.type for c in trades.columns}
        assert col_types["sym"] == "VARCHAR"
        assert col_types["price"] == "DOUBLE"
        assert col_types["account_id"] == "INT"  # the type is the one of the specs

    def test_draft_from_duckdb(self):
        repo = DuckDBCatalogReader(self.db_file, "finance_db").read()
        draft = draft_from_repository("Finance Draft", repo)
        assert "#### Table: trades → ?" in draft
        assert "#### Table: account_master → ?" in draft
        assert "VARCHAR" in draft
        assert "DOUBLE" in draft
