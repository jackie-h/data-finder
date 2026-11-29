import os

import pytest
from mapping_markdown.markdown_mapping import load, loads, save, to_markdown
from model_markdown.markdown_model import load as load_model
from model.m3 import Class, Date, ONE_TO_ONE, ZERO_TO_ONE
from model.relational import Database, Schema, Table, Column
from model.mapping import ProcessingDateMilestonesPropertyMapping, BusinessDateAndProcessingMilestonePropertyMapping, \
    BiTemporalMilestonePropertyMapping
from model.relational_mapping import RelationalEmbeddedSetMapping, RelationalPropertyMapping, Join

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
        from model.mapping import ProcessingDateMilestonesPropertyMapping
        root = SyntaxTreeNode(_md_parser.parse(self._MAPPING_WITH_INFINITE))
        nodes = root.children
        repo = _build_repository_from_content(nodes)
        assert repo is not None
        mapping = _loads_from_nodes(nodes, packages=[], repository=repo)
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
        from model.relational import Database, Schema, Table, Column

        pkg = Package("test")
        account_cls = Class("Account", [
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
        from model.relational import Database, Schema, Table, Column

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
        from model.relational import Database, Schema, Table, Column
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
        assert (_table_name(first_from), first_from.name) == ("employees", "home_country")
        assert (_table_name(first_to), first_to.name) == ("country_refs", "ref")
        assert (_table_name(country.target.lhs), country.target.lhs.name) == ("country_refs", "code")

    def test_the_other_properties_of_the_embedded_object_stay_columns(self):
        street = next(pm for pm in self._pm("home").target.property_mappings if pm.property.id == "street")
        assert isinstance(street.target, Column) and street.target.name == "street"

    def test_an_association_with_several_rows_is_a_path_through_tables(self):
        join = self._pm("citizenship").target
        assert isinstance(join, Join)
        (first_from, first_to), = join.via
        assert (first_from.name, _table_name(first_to)) == ("citizen_ref", "country_refs")
        assert (_table_name(join.lhs), join.lhs.name, _table_name(join.rhs), join.rhs.name) == \
            ("country_refs", "code", "countries", "code")

    def test_an_association_with_one_row_has_no_hops_before_it(self):
        mapping = load(FIXTURE)
        trade = next(rcm for rcm in mapping.mappings if rcm.clazz.name == "Trade")
        join = next(pm.target for pm in trade.property_mappings if isinstance(pm.target, Join))
        assert join.via == []

    def test_a_table_no_class_is_mapped_to_can_be_joined_through(self):
        assert not any(rcm.clazz.name == "country_refs" for rcm in self.mapping.mappings)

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
        path = self._with(tmp_path, "| code          | countries    | code          |\n\n#### Association: EmployeeCitizenship",
                          "| name          | countries    | code          |\n\n#### Association: EmployeeCitizenship")
        # the unresolved association is skipped with a warning, so the property is left unmapped and loading says so
        with pytest.raises(ValueError):
            load(path)

    def test_a_link_table_with_a_milestoning_scheme_keeps_it(self):
        join = self._pm("citizenship").target
        scheme = join.via[0][1].table.milestoning_scheme
        assert scheme is not None and scheme.name == "business_date_range"
        assert (scheme.business_date_from, scheme.business_date_to) == ("valid_from", "valid_to")

    def test_an_undefined_milestoning_scheme_on_a_link_table_is_refused(self, tmp_path):
        path = self._with(tmp_path, "(milestoning: business_date_range)\n", "(milestoning: nosuch)\n")
        with pytest.raises(ValueError, match="'nosuch' is not defined"):
            load(path)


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
