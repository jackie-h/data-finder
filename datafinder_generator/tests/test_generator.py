import os
import shutil
import sys
import tempfile

from mapping_markdown.markdown_mapping import load
from model.m3 import Property, String, Class, Package, Association, ONE_TO_ONE, ZERO_TO_MANY, ZERO_TO_ONE
from datafinder_generator.generator import generate, _class_package, _ensure_package_dirs, \
    _mapping_to_class_name, _mapping_to_filename


class TestMappingNaming:

    def test_class_name_from_spaced_name(self):
        assert _mapping_to_class_name("Finance Mapping") == "FinanceMappingContext"

    def test_class_name_from_numbered_name(self):
        assert _mapping_to_class_name("Test Mapping 1") == "TestMapping1Context"

    def test_class_name_from_single_word(self):
        assert _mapping_to_class_name("OrgMapping") == "OrgMappingContext"

    def test_filename_from_spaced_name(self):
        assert _mapping_to_filename("Finance Mapping") == "finance_mapping_context.py"

    def test_filename_from_numbered_name(self):
        assert _mapping_to_filename("Test Mapping 1") == "test_mapping_1_context.py"

    def test_filename_from_single_word(self):
        assert _mapping_to_filename("OrgMapping") == "orgmapping_context.py"


_FINANCE_MAPPING = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "mappings", "finance_mapping.md")
)


class TestClassPackage:

    def test_dotted_package_name_returned(self):
        from model.m3 import Class, Package
        pkg = Package("finance.reference_data")
        cls = Class("Account", [], pkg)
        assert _class_package(cls) == "finance.reference_data"

    def test_simple_name_returns_empty(self):
        from model.m3 import Class, Package
        pkg = Package("finance")
        cls = Class("Account", [], pkg)
        assert _class_package(cls) == ""

    def test_no_package_returns_empty(self):
        from model.m3 import Class
        cls = Class("Account", [], None)
        assert _class_package(cls) == ""


class TestEnsurePackageDirs:

    def test_creates_nested_dirs(self):
        with tempfile.TemporaryDirectory() as tmp:
            leaf = _ensure_package_dirs(tmp, "org.finance.trade")
            assert os.path.isdir(os.path.join(tmp, "org", "finance", "trade"))
            assert leaf == os.path.join(tmp, "org", "finance", "trade")

    def test_creates_init_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            _ensure_package_dirs(tmp, "org.finance.trade")
            assert os.path.isfile(os.path.join(tmp, "org", "__init__.py"))
            assert os.path.isfile(os.path.join(tmp, "org", "finance", "__init__.py"))
            assert os.path.isfile(os.path.join(tmp, "org", "finance", "trade", "__init__.py"))

    def test_idempotent_on_second_call(self):
        with tempfile.TemporaryDirectory() as tmp:
            _ensure_package_dirs(tmp, "a.b")
            _ensure_package_dirs(tmp, "a.b")  # should not raise


class TestGeneratePackageStructure:

    def setup_method(self):
        from model.relational import Database, Schema, Table
        self.tmp = tempfile.mkdtemp()
        repo = Database("finance_db", "duckdb://test.db")
        ref_data = Schema("ref_data", repo)
        trading = Schema("trading", repo)
        Table("account_master", [("ID", "INT"), ("ACCT_NAME", "VARCHAR"), ("BRANCH_ID", "INT"), ("DESK_ID", "INT"),
                                 ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref_data)
        Table("branch", [("ID", "INT"), ("CITY", "VARCHAR")], ref_data)
        Table("desk", [("ID", "INT"), ("NAME", "VARCHAR")], ref_data)
        Table("price", [("SYM", "VARCHAR"), ("PRICE", "DOUBLE"),
                        ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], ref_data)
        Table("contractualposition", [("DATE", "DATE"), ("QUANTITY", "DOUBLE"), ("NPV", "DOUBLE"),
                                          ("ACCOUNT_ID", "INT"), ("in_z", "TIMESTAMP"),
                                          ("out_z", "TIMESTAMP")], trading)
        Table("financialmeasure", [("DATE", "DATE"), ("ACCOUNT_ID", "INT"), ("MEASURE_TYPE", "VARCHAR"),
                                   ("MEASURE_VALUE", "DECIMAL(18,2)"), ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trading)
        Table("trades", [("sym", "VARCHAR"), ("price", "DOUBLE"),
                         ("is_settled", "BOOLEAN"), ("account_id", "INT"),
                         ("in_z", "TIMESTAMP"), ("out_z", "TIMESTAMP")], trading)
        self.mapping = load(_FINANCE_MAPPING, repo)

    def teardown_method(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        for mod in list(sys.modules.keys()):
            if mod.startswith("finance"):
                sys.modules.pop(mod, None)

    def test_finders_written_to_package_directories(self):
        generate(self.mapping, self.tmp)
        assert os.path.isfile(os.path.join(self.tmp, "finance", "reference_data", "account_finder.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "reference_data", "instrument_finder.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "trade", "trade_finder.py"))

    def test_base_files_written_to_package_directories(self):
        generate(self.mapping, self.tmp)
        assert os.path.isfile(os.path.join(self.tmp, "finance", "reference_data", "account_finder_base.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "reference_data", "instrument_finder_base.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "trade", "trade_finder_base.py"))

    def test_context_file_written_to_output_root(self):
        generate(self.mapping, self.tmp)
        assert os.path.isfile(os.path.join(self.tmp, "finance_mapping_context.py"))

    def test_init_files_created_at_every_level(self):
        generate(self.mapping, self.tmp)
        assert os.path.isfile(os.path.join(self.tmp, "finance", "__init__.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "reference_data", "__init__.py"))
        assert os.path.isfile(os.path.join(self.tmp, "finance", "trade", "__init__.py"))

    def test_generated_finder_uses_package_import_for_related_class(self):
        generate(self.mapping, self.tmp)
        trade_finder_path = os.path.join(self.tmp, "finance", "trade", "trade_finder.py")
        content = open(trade_finder_path).read()
        assert "from finance.reference_data.account_finder import AccountRelatedFinder" in content

    def test_generated_finders_hold_the_mapping_and_their_tables_are_in_the_schemas_of_its_data_stores(self):
        """So that a query is run on the runtime of its mapping and the connection of its data store (see ``datafinder.session``)."""
        generate(self.mapping, self.tmp)
        stores = open(os.path.join(self.tmp, "finance_mapping_stores.py")).read()
        assert "MAPPING = Mapping('Finance Mapping', [])" in stores
        assert "'finance_db.trading': Schema('trading', DATA_STORES['finance_db'])" in stores
        for path in (("finance", "trade", "trade_finder.py"), ("finance", "reference_data", "account_finder.py")):
            content = open(os.path.join(self.tmp, *path)).read()
            assert "from finance_mapping_stores import MAPPING, SCHEMAS" in content
            assert "mapping=MAPPING)" in content and "schema=SCHEMAS['finance_db." in content

    def test_generated_finder_imports_own_base(self):
        generate(self.mapping, self.tmp)
        trade_finder_path = os.path.join(self.tmp, "finance", "trade", "trade_finder.py")
        content = open(trade_finder_path).read()
        assert "from finance.trade.trade_finder_base import TradeFinderBase, TradeRelatedFinderBase" in content

    def test_generated_finder_is_importable(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from finance.trade.trade_finder import TradeFinder  # pyright: ignore[reportMissingImports]
            assert TradeFinder is not None
        finally:
            sys.path.remove(self.tmp)

    def test_finder_is_instance_based(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from finance.reference_data.account_finder import AccountFinder  # pyright: ignore[reportMissingImports]
            finder = AccountFinder()
            assert finder.id_() is not None
            assert finder.name() is not None
        finally:
            sys.path.remove(self.tmp)

    def test_reverse_association_on_account_finder(self):
        generate(self.mapping, self.tmp)
        account_finder_path = os.path.join(self.tmp, "finance", "reference_data", "account_finder.py")
        content = open(account_finder_path).read()
        assert "def trades(" in content

    def test_reverse_association_uses_lazy_import(self):
        generate(self.mapping, self.tmp)
        account_finder_path = os.path.join(self.tmp, "finance", "reference_data", "account_finder.py")
        content = open(account_finder_path).read()
        assert "from finance.trade.trade_finder import TradeRelatedFinder" in content

    def test_reverse_association_is_callable(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from finance.reference_data.account_finder import AccountFinder  # pyright: ignore[reportMissingImports]
            result = AccountFinder().trades()
            assert result is not None
        finally:
            sys.path.remove(self.tmp)

    def test_context_is_importable(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from finance_mapping_context import FinanceMappingContext  # pyright: ignore[reportMissingImports]
            ctx = FinanceMappingContext()
            assert ctx is not None
        finally:
            sys.path.remove(self.tmp)

    def test_context_exposes_all_finders(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from finance_mapping_context import FinanceMappingContext  # pyright: ignore[reportMissingImports]
            from finance.reference_data.account_finder_base import AccountFinderBase  # pyright: ignore[reportMissingImports]
            from finance.trade.trade_finder_base import TradeFinderBase  # pyright: ignore[reportMissingImports]
            ctx = FinanceMappingContext()
            assert isinstance(ctx.account, AccountFinderBase)
            assert isinstance(ctx.trade, TradeFinderBase)
        finally:
            sys.path.remove(self.tmp)

    def test_find_all_has_uniform_signature(self):
        generate(self.mapping, self.tmp)
        trade_finder_path = os.path.join(self.tmp, "finance", "trade", "trade_finder.py")
        content = open(trade_finder_path).read()
        assert "def find_all(self," in content
        assert "business_date" in content
        assert "processing_time" in content
        account_finder_path = os.path.join(self.tmp, "finance", "reference_data", "account_finder.py")
        content = open(account_finder_path).read()
        assert "def find_all(self," in content
        assert "business_date" in content
        assert "processing_time" in content

    def test_synthetic_milestoning_property_docstring_uses_display_name(self):
        generate(self.mapping, self.tmp)
        instrument_finder_path = os.path.join(self.tmp, "finance", "reference_data", "instrument_finder.py")
        content = open(instrument_finder_path).read()
        assert '"""Valid From"""' in content
        assert '"""Valid To"""' in content
        assert '"""validFrom"""' not in content
        assert '"""validTo"""' not in content

    def test_synthetic_milestoning_attribute_label_uses_display_name(self):
        generate(self.mapping, self.tmp)
        instrument_finder_path = os.path.join(self.tmp, "finance", "reference_data", "instrument_finder.py")
        content = open(instrument_finder_path).read()
        assert "' Valid From'" in content or "' Valid From'" in content
        assert "' validFrom'" not in content
        assert "' validTo'" not in content


class TestDualAssociationSameTarget:
    """Two associations from the same source class to the same target class
    (e.g. Contract.primary_owner and Contract.secondary_owner, both → Employee)
    must generate two distinct reverse navigation methods on EmployeeFinder.
    """

    def _build_mapping(self):
        from model.m3 import Integer
        from model.mapping import Mapping
        from model.relational import Database, Schema, Table
        from model.relational_mapping import RelationalClassMapping, RelationalNavigationPropertyMapping, RelationalPropertyMapping, Join

        pkg = Package("org")
        employee_cls = Class("Employee", [
            Property("Id", "id", Integer, ONE_TO_ONE),
            Property("Name", "name", String, ZERO_TO_ONE),
        ], pkg)
        contract_cls = Class("Contract", [
            Property("Id", "id", Integer, ONE_TO_ONE),
            Property("Primary Owner", "primaryOwner", employee_cls, ZERO_TO_ONE),
            Property("Secondary Owner", "secondaryOwner", employee_cls, ZERO_TO_ONE),
        ], pkg)
        Association("ContractPrimaryOwner", "Contract", ONE_TO_ONE,
                    "Primary Owner", "primaryOwner",
                    "Employee", ZERO_TO_MANY,
                    "Primary Owner Contracts", "primaryOwnerContracts", pkg)
        Association("ContractSecondaryOwner", "Contract", ONE_TO_ONE,
                    "Secondary Owner", "secondaryOwner",
                    "Employee", ZERO_TO_MANY,
                    "Secondary Owner Contracts", "secondaryOwnerContracts", pkg)

        repo = Database("org_db", "duckdb://org.db")
        schema = Schema("hr", repo)
        emp_table = Table("employees", [("id", "INT"), ("name", "VARCHAR")], schema, primary_key=["id"])
        emp_id_col, emp_name_col = emp_table.columns

        contract_table = Table("contracts", [("id", "INT"), ("primary_owner_id", "INT"), ("secondary_owner_id", "INT")],
                               schema, primary_key=["id"])
        contract_id_col, primary_fk_col, secondary_fk_col = contract_table.columns

        emp_id_pm = RelationalPropertyMapping(employee_cls.property("id"), emp_id_col, employee_cls.name)
        emp_name_pm = RelationalPropertyMapping(employee_cls.property("name"), emp_name_col, employee_cls.name)
        emp_rcm = RelationalClassMapping(employee_cls, [emp_id_pm, emp_name_pm])

        contract_id_pm = RelationalPropertyMapping(contract_cls.property("id"), contract_id_col, contract_cls.name)
        primary_join = Join(primary_fk_col, emp_id_col)
        primary_pm = RelationalNavigationPropertyMapping(contract_cls.property("primaryOwner"), primary_join, contract_cls.name, employee_cls.name)
        secondary_join = Join(secondary_fk_col, emp_id_col)
        secondary_pm = RelationalNavigationPropertyMapping(contract_cls.property("secondaryOwner"), secondary_join, contract_cls.name, employee_cls.name)
        contract_rcm = RelationalClassMapping(contract_cls, [contract_id_pm, primary_pm, secondary_pm])

        return Mapping("OrgMapping", [emp_rcm, contract_rcm])

    def setup_method(self):
        self.tmp = tempfile.mkdtemp()
        self.mapping = self._build_mapping()

    def teardown_method(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        for mod in list(sys.modules.keys()):
            if mod.startswith("org"):
                sys.modules.pop(mod, None)

    def test_employee_finder_has_both_reverse_methods(self):
        generate(self.mapping, self.tmp)
        content = open(os.path.join(self.tmp, "employee_finder.py")).read()
        assert "def primary_owner_contracts(" in content
        assert "def secondary_owner_contracts(" in content

    def test_reverse_methods_are_distinct_not_shadowed(self):
        generate(self.mapping, self.tmp)
        content = open(os.path.join(self.tmp, "employee_finder.py")).read()
        assert "primary_owner_id" in content
        assert "secondary_owner_id" in content

    def test_both_reverse_methods_callable_and_independent(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from employee_finder import EmployeeFinder  # pyright: ignore[reportMissingImports]
            emp = EmployeeFinder()
            primary = emp.primary_owner_contracts()
            secondary = emp.secondary_owner_contracts()
            assert primary is not None
            assert secondary is not None
            assert primary is not secondary
        finally:
            sys.path.remove(self.tmp)


class TestCamelCaseReverseAssocMethodName:
    """When an association's source_property is camelCase (e.g. 'relatedEntities'),
    the generated reverse navigation method on the target finder must be snake_case
    ('related_entities'), not the raw camelCase string.
    """

    def _build_mapping(self):
        from model.m3 import Integer
        from model.mapping import Mapping
        from model.relational import Database, Schema, Table
        from model.relational_mapping import RelationalClassMapping, RelationalNavigationPropertyMapping, RelationalPropertyMapping, Join

        pkg = Package("org")
        entity_cls = Class("Entity", [
            Property("Id", "id", Integer, ONE_TO_ONE),
        ], pkg)
        tag_cls = Class("Tag", [
            Property("Id", "id", Integer, ONE_TO_ONE),
            Property("Related Entity", "relatedEntity", entity_cls, ZERO_TO_ONE),
        ], pkg)
        Association("TagEntity", "Tag", ONE_TO_ONE,
                    "Related Entity", "relatedEntity",
                    "Entity", ZERO_TO_MANY,
                    "Related Entities", "relatedEntities", pkg)

        repo = Database("org_db", "duckdb://org.db")
        schema = Schema("data", repo)
        entity_table = Table("entities", [("id", "INT")], schema, primary_key=["id"])
        (entity_id_col,) = entity_table.columns

        tag_table = Table("tags", [("id", "INT"), ("entity_id", "INT")], schema, primary_key=["id"])
        tag_id_col, fk_col = tag_table.columns

        entity_id_pm = RelationalPropertyMapping(entity_cls.property("id"), entity_id_col, entity_cls.name)
        entity_rcm = RelationalClassMapping(entity_cls, [entity_id_pm])

        tag_id_pm = RelationalPropertyMapping(tag_cls.property("id"), tag_id_col, tag_cls.name)
        join = Join(fk_col, entity_id_col)
        tag_entity_pm = RelationalNavigationPropertyMapping(tag_cls.property("relatedEntity"), join, tag_cls.name, entity_cls.name)
        tag_rcm = RelationalClassMapping(tag_cls, [tag_id_pm, tag_entity_pm])

        return Mapping("OrgMapping", [entity_rcm, tag_rcm])

    def setup_method(self):
        self.tmp = tempfile.mkdtemp()
        self.mapping = self._build_mapping()

    def teardown_method(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        for mod in list(sys.modules.keys()):
            if mod.startswith("org") or mod in ("entity_finder", "tag_finder",
                                                 "entity_finder_base", "tag_finder_base"):
                sys.modules.pop(mod, None)

    def test_reverse_method_is_snake_case(self):
        generate(self.mapping, self.tmp)
        content = open(os.path.join(self.tmp, "entity_finder.py")).read()
        assert "def related_entities(" in content

    def test_camel_case_method_not_generated(self):
        generate(self.mapping, self.tmp)
        content = open(os.path.join(self.tmp, "entity_finder.py")).read()
        assert "def relatedEntities(" not in content

    def test_reverse_method_is_callable(self):
        generate(self.mapping, self.tmp)
        sys.path.insert(0, self.tmp)
        try:
            from entity_finder import EntityFinder  # pyright: ignore[reportMissingImports]
            result = EntityFinder().related_entities()
            assert result is not None
        finally:
            sys.path.remove(self.tmp)


class TestAssociationPropertyDocstring:
    """The docstring on a forward navigation property should use the Property display name,
    not the camelCase id (e.g. 'Account' not 'account')."""

    def _build_mapping(self):
        from model.m3 import Integer
        from model.mapping import Mapping
        from model.relational import Database, Table
        from model.relational_mapping import RelationalClassMapping, RelationalNavigationPropertyMapping, RelationalPropertyMapping, Join

        pkg = Package("finance")
        account_cls = Class("Account", [Property("Id", "id", Integer, ONE_TO_ONE)], pkg)
        trade_cls = Class("Trade", [
            Property("Id", "id", Integer, ONE_TO_ONE),
            Property("Account", "account", account_cls, ZERO_TO_ONE),
        ], pkg)
        Association("TradeAccount", "Trade", ONE_TO_ONE, "Account", "account",
                    "Account", ZERO_TO_MANY, "Trades", "trades", pkg)

        repo = Database("finance_db", "duckdb://finance.db")
        schema = __import__("model.relational", fromlist=["Schema"]).Schema("ref", repo)
        acct_table = Table("accounts", [("id", "INT")], schema, primary_key=["id"])
        (acct_id_col,) = acct_table.columns
        trade_table = Table("trades", [("id", "INT"), ("account_id", "INT")], schema, primary_key=["id"])
        trade_id_col, fk_col = trade_table.columns

        acct_id_pm = RelationalPropertyMapping(account_cls.property("id"), acct_id_col, account_cls.name)
        acct_rcm = RelationalClassMapping(account_cls, [acct_id_pm])

        trade_id_pm = RelationalPropertyMapping(trade_cls.property("id"), trade_id_col, trade_cls.name)
        join = Join(fk_col, acct_id_col)
        trade_acct_pm = RelationalNavigationPropertyMapping(trade_cls.property("account"), join, trade_cls.name, account_cls.name)
        trade_rcm = RelationalClassMapping(trade_cls, [trade_id_pm, trade_acct_pm])

        return Mapping("FinanceMapping", [acct_rcm, trade_rcm])

    def setup_method(self):
        self.tmp = tempfile.mkdtemp()
        self.mapping = self._build_mapping()

    def teardown_method(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        for mod in list(sys.modules.keys()):
            if mod in ("trade_finder", "trade_finder_base", "account_finder", "account_finder_base"):
                sys.modules.pop(mod, None)

    def test_forward_nav_docstring_uses_display_name(self):
        generate(self.mapping, self.tmp)
        content = open(os.path.join(self.tmp, "trade_finder.py")).read()
        assert '"""Account"""' in content
        assert '"""account"""' not in content


class TestProcessingSnapshotFinder:
    """A table with a processing snapshot is read at one processing time or over a range of them."""

    def setup_method(self):
        from datafinder_examples import example_path
        from model.relational import Database, Schema, Table
        repo = Database("snapshots_db", "duckdb://test.db")
        schema = Schema("mkt", repo)
        Table("quotes", [("id", "INT"), ("symbol", "VARCHAR"), ("price", "DOUBLE"),
                         ("taken_at", "TIMESTAMP")], schema)
        Table("positions", [("id", "INT"), ("symbol", "VARCHAR")], schema)
        self.mapping = load(str(example_path("processing_snapshot_mapping.md")), repo)
        self.tmp = tempfile.mkdtemp()
        generate(self.mapping, self.tmp)

    def teardown_method(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _read(self, name):
        return open(os.path.join(self.tmp, "snapshots", "market", name)).read()

    def test_the_snapshot_finder_has_a_processing_range_and_no_business_range(self):
        content = self._read("quote_finder.py")
        assert "def find_for_processing_range(self," in content
        assert "def find_for_date_range" not in content
        assert "SingleProcessingDatetimeColumn(" in content

    def test_the_base_finder_declares_the_processing_range(self):
        assert "def find_for_processing_range(self," in self._read("quote_finder_base.py")

    def test_a_finder_with_no_milestoning_has_neither_range(self):
        content = self._read("position_finder.py")
        assert "find_for_processing_range" not in content and "find_for_date_range" not in content


class TestJoinsThroughTablesFinder:
    """A property of an embedded object that reaches another table, and a property mapped through other tables."""

    def setup_method(self):
        from datafinder_examples import example_path
        from model.relational import Database, Schema, Table
        repo = Database("hr_db", "duckdb://test.db")
        schema = Schema("hr", repo)
        Table("employees", [("id", "INT"), ("name", "VARCHAR"), ("street", "VARCHAR"),
                            ("postcode", "VARCHAR"), ("department_code", "VARCHAR")], schema)
        Table("postcode_areas", [("postcode", "VARCHAR"), ("country_code", "VARCHAR")], schema)
        Table("countries", [("code", "VARCHAR"), ("name", "VARCHAR")], schema)
        Table("projects", [("id", "INT"), ("name", "VARCHAR")], schema)
        Table("assignments", [("employee_id", "INT"), ("project_id", "INT")], schema)
        Table("departments", [("code", "VARCHAR"), ("cost_centre_code", "VARCHAR")], schema)
        Table("cost_centres", [("code", "VARCHAR"), ("site_code", "VARCHAR")], schema)
        Table("sites", [("code", "VARCHAR"), ("name", "VARCHAR")], schema)
        Table("citizenships", [("id", "INT"), ("employee_id", "INT"), ("country_code", "VARCHAR"), ("valid_from", "DATE"),
                               ("valid_to", "DATE")], schema)
        self.tmp = tempfile.mkdtemp()
        generate(load(str(example_path("joins_through_tables_mapping.md")), repo), self.tmp)
        for m in ("people", "people.hr", "people.hr.employee_finder", "people.hr.employee_finder_base",
                  "people.hr.country_finder", "people.hr.country_finder_base"):
            sys.modules.pop(m, None)
        sys.path.insert(0, self.tmp)
        from people.hr.employee_finder import EmployeeFinder  # pyright: ignore[reportMissingImports]
        self.finder = EmployeeFinder()

    def teardown_method(self):
        if self.tmp in sys.path:
            sys.path.remove(self.tmp)
        for m in list(sys.modules):
            if m == "people" or m.startswith("people."):
                del sys.modules[m]
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_property_of_an_embedded_object_is_read_through_the_tables_on_the_way(self):
        f = self.finder
        sql = f.find_all([f.home().country().name()]).to_sql()
        assert ("FROM hr.employees AS t0 LEFT OUTER JOIN hr.postcode_areas AS t2 ON (t0.postcode = t2.postcode) "
                "LEFT OUTER JOIN hr.countries AS t1 ON (t1.code = t2.country_code)") in sql

    def test_the_embedded_columns_of_the_same_object_need_no_join(self):
        f = self.finder
        assert "JOIN" not in f.find_all([f.home().street()]).to_sql()

    def test_a_property_mapped_through_tables_is_read_through_them(self):
        f = self.finder
        sql = f.find_all([f.site().name()]).to_sql()
        assert ("LEFT OUTER JOIN hr.departments AS t2 ON (t0.department_code = t2.code) "
                "LEFT OUTER JOIN hr.cost_centres AS t3 ON (t2.cost_centre_code = t3.code) "
                "LEFT OUTER JOIN hr.sites AS t1 ON (t1.code = t3.site_code)") in sql

    def test_the_tables_on_the_way_add_nothing_to_a_display_name(self):
        f = self.finder
        sql = f.find_all([f.home().country().name(), f.site().name()]).to_sql()
        assert 'AS "Home Country Name"' in sql and 'AS "Site Name"' in sql

    def test_a_filter_on_a_property_through_tables_joins_them(self):
        f = self.finder
        sql = f.find_all([f.id_()], f.site().name().eq("London")).to_sql()
        assert "JOIN hr.cost_centres" in sql and "t1.name = 'London'" in sql

    def test_a_property_through_tables_has_no_reverse_accessor(self):
        from people.hr.site_finder import SiteFinder  # pyright: ignore[reportMissingImports]
        assert not hasattr(SiteFinder(), "site")
