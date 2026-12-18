"""Tests of markdown_model.py: loading and writing a model, and its inheritance."""
import os
import tempfile

import pytest

from model.m3 import Association, Class, Double, Integer, Multiplicity, ONE_TO_ONE, Package, String, TaggedValue, ZERO_TO_MANY, ZERO_TO_ONE
from model_markdown.markdown_model import load, loads, save, to_markdown


# --- from test_markdown_model.py

FIXTURE = os.path.join(os.path.dirname(__file__), "finance.md")


class TestMarkdownLoad:

    def setup_method(self):
        self.packages = load(FIXTURE)
        self.pkg = self.packages[0]
        self.classes = [c for c in self.pkg.children if isinstance(c, Class)]
        self.associations = [a for a in self.pkg.children if isinstance(a, Association)]
        self.by_name = {c.name: c for c in self.classes}

    def test_package_name(self):
        assert len(self.packages) == 1
        assert self.pkg.name == "finance"

    def test_classes_in_package_children(self):
        assert set(self.by_name.keys()) == {"Account", "Instrument", "Trade"}

    def test_account_properties(self):
        account = self.by_name["Account"]
        assert account.property("id").type == Integer
        assert account.property("name").type == String

    def test_key_indicator(self):
        account = self.by_name["Account"]
        assert TaggedValue.KEY in account.property("id").tagged_values
        assert TaggedValue.KEY not in account.property("name").tagged_values

    def test_class_description(self):
        account = self.by_name["Account"]
        assert "Trading account" in account.tagged_values[TaggedValue.DOC].value

    def test_property_description(self):
        trade = self.by_name["Trade"]
        assert "symbol" in trade.property("symbol").tagged_values[TaggedValue.DOC].value.lower()

    def test_cross_class_reference(self):
        trade = self.by_name["Trade"]
        account_class = self.by_name["Account"]
        assert trade.property("account").type is account_class

    def test_association_in_package_children(self):
        assert len(self.associations) == 1
        assoc = self.associations[0]
        assert assoc.name == "TradeAccount"
        assert assoc.source == "Trade"
        assert assoc.target == "Account"

    def test_association_description(self):
        assoc = self.associations[0]
        assert "Links a trade" in assoc.tagged_values[TaggedValue.DOC].value

    def test_association_multiplicity(self):
        assoc = self.associations[0]
        assert assoc.source_multiplicity is ONE_TO_ONE
        assert assoc.target_multiplicity is ZERO_TO_MANY

    def test_association_properties(self):
        assoc = self.associations[0]
        assert assoc.source_property.id == "account"
        assert assoc.source_property.name == "Account"
        assert assoc.target_property is not None
        assert assoc.target_property.id == "trades"
        assert assoc.target_property.name == "Trades"

    def test_association_adds_source_property_to_source_class(self):
        trade = self.by_name["Trade"]
        assert "account" in trade.all_properties()
        assert trade.property("account").type is self.by_name["Account"]

    def test_association_adds_target_property_to_target_class(self):
        account = self.by_name["Account"]
        assert "trades" in account.all_properties()
        assert account.property("trades").type is self.by_name["Trade"]

    def test_class_package(self):
        for cls in self.classes:
            assert cls.package is self.pkg


class TestMarkdownColumnValidation:

    def test_extra_property_column_raises(self):
        content = """
## Sub-Domain: finance

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id | Type    | Key | Description | Notes         |
|----------|----|---------|-----|-------------|---------------|
| id       | id | Integer | Y   |             | internal only |
"""
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content)

    def test_missing_property_column_raises(self):
        content = """
## Sub-Domain: finance

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Type    | Key | Description |
|----------|---------|-----|-------------|
| id       | Integer | Y   |             |
"""
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content)

    def test_extra_class_header_column_raises(self):
        content = """
## Sub-Domain: finance

### Class: Account

| Name    | Description     | Owner   |
|---------|-----------------|---------|
| Account | Trading account | finance |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| id       | id | Integer | 1            | Y   |             |
"""
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content)

    def test_extra_association_column_raises(self):
        content = """
## Sub-Domain: finance

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description | Cardinality |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|-------------|
| TradeAccount | Trade  | Account              | account            | 1                   | Account | Trades               | trades             | *                   | A link      | many-to-one |
"""
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content)

    def test_missing_association_column_raises(self):
        content = """
## Sub-Domain: finance

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Multiplicity | Target  | Target Property Name | Target Multiplicity | Description |
|--------------|--------|----------------------|---------------------|---------|----------------------|---------------------|-------------|
| TradeAccount | Trade  | Trades               | *                   | Account | Account              | 1                   |             |
"""
        with pytest.raises(ValueError, match="unexpected headers"):
            loads(content)


class TestMarkdownSave:

    def setup_method(self):
        self.packages = load(FIXTURE)

    def test_roundtrip(self):
        content = to_markdown("Finance Model", self.packages)
        packages2 = loads(content)

        classes2 = [c for c in packages2[0].children if isinstance(c, Class)]
        assocs2 = [a for a in packages2[0].children if isinstance(a, Association)]
        by_name = {c.name: c for c in classes2}
        assert set(by_name.keys()) == {"Account", "Instrument", "Trade"}
        assert by_name["Account"].property("id").type == Integer
        assert TaggedValue.KEY in by_name["Account"].property("id").tagged_values
        assert len(assocs2) == 1
        assert assocs2[0].name == "TradeAccount"

    def test_save_to_file(self):
        with tempfile.NamedTemporaryFile(suffix=".md", delete=False, mode="w") as f:
            path = f.name
        try:
            save(path, "Finance Model", self.packages)
            packages2 = load(path)
            classes2 = [c for c in packages2[0].children if isinstance(c, Class)]
            assert len(classes2) == 3
        finally:
            os.unlink(path)

    def test_generated_markdown_has_sub_domain(self):
        content = to_markdown("Finance Model", self.packages)
        assert "## Sub-Domain: finance" in content

    def test_generated_markdown_has_association(self):
        content = to_markdown("Finance Model", self.packages)
        assert "### Association: TradeAccount" in content

    def test_multiplicity_roundtrip(self):
        content = to_markdown("Finance Model", self.packages)
        packages2 = loads(content)
        assocs2 = [a for a in packages2[0].children if isinstance(a, Association)]
        assert assocs2[0].source_multiplicity is ONE_TO_ONE
        assert assocs2[0].target_multiplicity is ZERO_TO_MANY

    def test_property_roundtrip(self):
        content = to_markdown("Finance Model", self.packages)
        packages2 = loads(content)
        assocs2 = [a for a in packages2[0].children if isinstance(a, Association)]
        assert assocs2[0].source_property.id == "account"
        target_property = assocs2[0].target_property
        assert target_property is not None and target_property.id == "trades"

    def test_missing_multiplicity_raises(self):
        content = """
## Sub-Domain: finance

### Association: TradeAccount

| Name         | Source | Target  | Description |
|--------------|--------|---------|-------------|
| TradeAccount | Trade  | Account |             |
"""
        with pytest.raises(ValueError, match="Source Multiplicity"):
            loads(content)

    def test_missing_property_raises(self):
        content = """
## Sub-Domain: finance

### Association: TradeAccount

| Name         | Source | Source Multiplicity | Target  | Target Multiplicity | Description |
|--------------|--------|---------------------|---------|---------------------|-------------|
| TradeAccount | Trade  | *                   | Account | 1                   |             |
"""
        with pytest.raises(ValueError, match="Source Property"):
            loads(content)


class TestAssociationPropertyConflictValidation:

    def test_target_property_conflicts_with_class_property_raises(self):
        content = """
## Sub-Domain: finance

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Class: Trade

| Name  | Description |
|-------|-------------|
| Trade |             |

| Property | Id      | Type    | Multiplicity | Key | Description      |
|----------|---------|---------|--------------|-----|------------------|
| Symbol   | symbol  | String  | 1            | Y   |                  |
| Account  | account | Account | 1            |     | The trading account |

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| TradeAccount | Trade  | Account              | account            | 1                   | Account | Trades               | trades             | *                   |             |
"""
        with pytest.raises(ValueError, match="property 'account'.*conflicts.*Association 'TradeAccount'"):
            loads(content)

    def test_source_property_conflicts_with_class_property_raises(self):
        content = """
## Sub-Domain: finance

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id     | Type  | Multiplicity | Key | Description |
|----------|--------|-------|--------------|-----|-------------|
| Id       | id     | Integer | 1            | Y |             |
| Trades   | trades | String  | 1            |   |             |

### Class: Trade

| Name  | Description |
|-------|-------------|
| Trade |             |

| Property | Id     | Type   | Multiplicity | Key | Description |
|----------|--------|--------|--------------|-----|-------------|
| Symbol   | symbol | String | 1            | Y   |             |

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| TradeAccount | Trade  | Account              | account            | 1                   | Account | Trades               | trades             | *                   |             |
"""
        with pytest.raises(ValueError, match="property 'trades'.*conflicts.*Association 'TradeAccount'"):
            loads(content)


class TestPropertyMultiplicityColumn:

    def _model(self, multiplicity: str) -> str:
        return f"""# Test

## Sub-Domain: Test

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Name     | name | String  | {multiplicity} |     |             |
"""

    @pytest.mark.parametrize("text,is_many", [("1", False), ("0..1", False), ("*", True), ("1..*", True), ("2", True), ("7", True)])
    def test_multiplicity_is_loaded(self, text, is_many):
        packages = loads(self._model(text))
        account = next(c for c in packages[0].children if isinstance(c, Class))
        assert str(account.property("name").multiplicity) == text
        assert account.property("name").multiplicity.is_many() == is_many

    @pytest.mark.parametrize("text", ["lots", "*..1", "1..**"])
    def test_invalid_multiplicity_names_the_class_and_property(self, text):
        with pytest.raises(ValueError, match=r"Property 'name' of class 'Account': Invalid multiplicity"):
            loads(self._model(text))

    def test_blank_multiplicity_raises(self):
        with pytest.raises(ValueError, match="must specify a Multiplicity"):
            loads(self._model(" "))

    def test_multiplicity_survives_a_save_and_load(self):
        packages = loads(self._model("0..1"))
        reloaded = loads(to_markdown("Test", packages))
        account = next(c for c in reloaded[0].children if isinstance(c, Class))
        assert str(account.property("name").multiplicity) == "0..1"

    def test_association_navigation_properties_take_the_association_multiplicity(self):
        packages = loads(_ASSOC_MODEL)
        trade = next(c for c in packages[0].children if isinstance(c, Class) and c.name == "Trade")
        account = next(c for c in packages[0].children if isinstance(c, Class) and c.name == "Account")
        assert not trade.property("account").multiplicity.is_many()
        assert account.property("trades").multiplicity.is_many()


_ASSOC_MODEL = """# Test

## Sub-Domain: Test

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Class: Trade

| Name  | Description |
|-------|-------------|
| Trade |             |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| TradeAccount | Trade  | Account              | account            | 1                   | Account | Trades               | trades             | *                   |             |
"""


class TestAssociationMultiplicityValues:

    @pytest.mark.parametrize("text", ["1", "0..1", "*", "1..*"])
    def test_every_multiplicity_form_is_accepted_on_both_ends(self, text):
        model = _ASSOC_MODEL.replace("| *                   |", f"| {text:<19} |").replace(
            "| 1                   |", f"| {text:<19} |")
        assoc = next(c for c in loads(model)[0].children if isinstance(c, Association))
        assert str(assoc.source_multiplicity) == text
        assert str(assoc.target_multiplicity) == text

    def test_invalid_association_multiplicity_raises(self):
        with pytest.raises(ValueError, match="Source Multiplicity"):
            loads(_ASSOC_MODEL.replace("| 1                   |", "| lots                |"))


class TestOneWayAssociation:

    _ONE_WAY = _ASSOC_MODEL.replace(
        "| Account              | account            | 1                   | Account | Trades               | trades             | *                   |",
        "| Instrument           | instrument         | 0..1                | Account |                      |                    | *                   |",
    )

    def _classes(self, model):
        packages = loads(model)
        return {c.name: c for c in packages[0].children if isinstance(c, Class)}, packages

    def test_the_source_class_gets_the_property_and_the_target_class_gets_none(self):
        classes, packages = self._classes(self._ONE_WAY)
        assoc = next(c for c in packages[0].children if isinstance(c, Association))
        assert assoc.target_property is None
        assert str(assoc.target_multiplicity) == "*"
        assert str(classes["Trade"].property("instrument").multiplicity) == "0..1"
        assert "trades" not in classes["Account"].all_properties()

    def test_an_absent_target_property_is_written_back_as_empty_cells(self):
        _, packages = self._classes(self._ONE_WAY)
        reloaded = loads(to_markdown("Test", packages))
        assoc = next(c for c in reloaded[0].children if isinstance(c, Association))
        assert assoc.target_property is None
        assert assoc.source_property.id == "instrument"

    def test_a_target_property_id_without_a_name_is_an_error(self):
        model = self._ONE_WAY.replace("|                      |                    | *   ", "|                      | trades             | *   ")
        with pytest.raises(ValueError, match="both be given, or both left empty"):
            loads(model)

    def test_the_source_property_is_mandatory(self):
        model = self._ONE_WAY.replace("| Instrument           | instrument         |", "|                      |                    |")
        with pytest.raises(ValueError, match="Source Property"):
            loads(model)


# --- from test_inheritance.py

FIXTURE_inheritance = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "models", "orgchart_inheritance.md"))


DIAMOND_FIXTURE = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "datafinder_specs", "specs", "models", "diamond_model.md"))


class TestSuperclassParsing:

    def setup_method(self):
        self.packages = load(FIXTURE_inheritance)
        self.pkg = self.packages[0]
        self.by_name = {c.name: c for c in self.pkg.children if isinstance(c, Class)}

    def test_no_superclasses_on_base_class(self):
        assert self.by_name["Person"].superclasses == []

    def test_single_superclass_parsed(self):
        employee = self.by_name["Employee"]
        super_names = [s.name for s in employee.superclasses]
        assert "Person" in super_names

    def test_multiple_superclasses_parsed(self):
        employee = self.by_name["Employee"]
        super_names = [s.name for s in employee.superclasses]
        assert super_names == ["Person", "Contactable"]

    def test_superclass_is_class_object(self):
        employee = self.by_name["Employee"]
        assert all(isinstance(s, Class) for s in employee.superclasses)

    def test_superclass_identity(self):
        employee = self.by_name["Employee"]
        assert employee.superclasses[0] is self.by_name["Person"]
        assert employee.superclasses[1] is self.by_name["Contactable"]


class TestAllProperties:

    def setup_method(self):
        self.packages = load(FIXTURE_inheritance)
        self.pkg = self.packages[0]
        self.by_name = {c.name: c for c in self.pkg.children if isinstance(c, Class)}

    def test_base_class_all_properties_equals_own(self):
        person = self.by_name["Person"]
        assert set(person.all_properties()) == set(person.properties)

    def test_subclass_inherits_parent_properties(self):
        employee = self.by_name["Employee"]
        all_props = employee.all_properties()
        assert "id" in all_props
        assert "firstName" in all_props
        assert "lastName" in all_props

    def test_subclass_inherits_from_all_parents(self):
        employee = self.by_name["Employee"]
        all_props = employee.all_properties()
        assert "email" in all_props  # from Contactable

    def test_subclass_own_properties_present(self):
        employee = self.by_name["Employee"]
        all_props = employee.all_properties()
        assert "department" in all_props
        assert "manager" in all_props

    def test_own_property_overrides_inherited(self):
        content = """\
## Sub-Domain: test

### Class: Base

| Name | Description |
|------|-------------|
| Base |             |

| Property | Id  | Type    | Multiplicity | Key | Description |
|----------|-----|---------|--------------|-----|-------------|
| Id       | id  | String  | 1            | Y   |             |

### Class: Child extends Base

| Name  | Description |
|-------|-------------|
| Child |             |

| Property | Id  | Type    | Multiplicity | Key | Description |
|----------|-----|---------|--------------|-----|-------------|
| Id       | id  | Integer | 1            | Y   |             |
"""
        pkgs = loads(content)
        by_name = {c.name: c for c in pkgs[0].children if isinstance(c, Class)}
        assert by_name["Child"].all_properties()["id"].type == Integer

    def test_inherited_property_type_resolved(self):
        employee = self.by_name["Employee"]
        assert employee.all_properties()["id"].type == Integer

    def test_left_to_right_mro(self):
        content = """\
## Sub-Domain: test

### Class: A

| Name | Description |
|------|-------------|
| A    |             |

| Property | Id | Type   | Multiplicity | Key | Description |
|----------|----|--------|--------------|-----|-------------|
| X        | x  | String | 1            |     |             |

### Class: B

| Name | Description |
|------|-------------|
| B    |             |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| X        | x  | Integer | 1            |     |             |

### Class: C extends A, B

| Name | Description |
|------|-------------|
| C    |             |

| Property | Id  | Type   | Multiplicity | Key | Description |
|----------|-----|--------|--------------|-----|-------------|
| Note     | note| String | 1            |     |             |
"""
        pkgs = loads(content)
        by_name = {c.name: c for c in pkgs[0].children if isinstance(c, Class)}
        # B overrides A for 'x'; C has no own 'x', so B's wins
        assert by_name["C"].all_properties()["x"].type == Integer


class TestForwardReference:

    def test_superclass_defined_after_subclass(self):
        content = """\
## Sub-Domain: test

### Class: Child extends Parent

| Name  | Description |
|-------|-------------|
| Child |             |

| Property | Id  | Type   | Multiplicity | Key | Description |
|----------|-----|--------|--------------|-----|-------------|
| Own      | own | String | 1            |     |             |

### Class: Parent

| Name   | Description |
|--------|-------------|
| Parent |             |

| Property | Id       | Type    | Multiplicity | Key | Description |
|----------|----------|---------|--------------|-----|-------------|
| Base Id  | baseId   | Integer | 1            | Y   |             |
"""
        pkgs = loads(content)
        by_name = {c.name: c for c in pkgs[0].children if isinstance(c, Class)}
        assert by_name["Child"].superclasses[0] is by_name["Parent"]
        assert "baseId" in by_name["Child"].all_properties()


class TestDiamondInheritance:
    """A extends B, C — both B and C extend D — D's properties must appear exactly once."""

    def setup_method(self):
        packages = load(DIAMOND_FIXTURE)
        self.by_name = {c.name: c for c in packages[0].children if isinstance(c, Class)}

    def test_diamond_base_has_expected_properties(self):
        assert set(self.by_name["Auditable"].properties) == {"id", "createdAt"}

    def test_trackable_inherits_from_auditable(self):
        assert self.by_name["Trackable"].superclasses[0] is self.by_name["Auditable"]

    def test_versioned_inherits_from_auditable(self):
        assert self.by_name["Versioned"].superclasses[0] is self.by_name["Auditable"]

    def test_record_inherits_from_trackable_and_versioned(self):
        super_names = [s.name for s in self.by_name["Record"].superclasses]
        assert super_names == ["Trackable", "Versioned"]

    def test_diamond_base_properties_appear_exactly_once(self):
        all_props = self.by_name["Record"].all_properties()
        assert list(all_props.keys()).count("id") == 1
        assert list(all_props.keys()).count("createdAt") == 1

    def test_all_properties_count_is_correct(self):
        # id, created_at (from Auditable) + updated_at (Trackable) + version (Versioned) + record_name (own) = 5
        assert len(self.by_name["Record"].all_properties()) == 5

    def test_all_expected_properties_present(self):
        all_props = self.by_name["Record"].all_properties()
        assert set(all_props) == {"id", "createdAt", "updatedAt", "version", "recordName"}

    def test_diamond_property_identity_is_auditable_instance(self):
        # The 'id' property in Record should be the same object as the one in Auditable
        auditable_id = self.by_name["Auditable"].properties["id"]
        record_id = self.by_name["Record"].all_properties()["id"]
        assert record_id is auditable_id

    def test_diamond_roundtrip(self):
        packages = load(DIAMOND_FIXTURE)
        content = to_markdown("Diamond", packages)
        packages2 = loads(content)
        by_name2 = {c.name: c for c in packages2[0].children if isinstance(c, Class)}
        assert len(by_name2["Record"].all_properties()) == 5
        assert set(by_name2["Record"].all_properties()) == {"id", "createdAt", "updatedAt", "version", "recordName"}


class TestRoundtrip:

    def test_roundtrip_preserves_superclasses(self):
        packages = load(FIXTURE_inheritance)
        content = to_markdown("Org Chart", packages)
        packages2 = loads(content)
        by_name2 = {c.name: c for c in packages2[0].children if isinstance(c, Class)}
        super_names = [s.name for s in by_name2["Employee"].superclasses]
        assert super_names == ["Person", "Contactable"]

    def test_roundtrip_no_superclass_unchanged(self):
        packages = load(FIXTURE_inheritance)
        content = to_markdown("Org Chart", packages)
        packages2 = loads(content)
        by_name2 = {c.name: c for c in packages2[0].children if isinstance(c, Class)}
        assert by_name2["Person"].superclasses == []

    def test_extends_written_to_markdown(self):
        packages = load(FIXTURE_inheritance)
        content = to_markdown("Org Chart", packages)
        assert "### Class: Employee extends Person, Contactable" in content

    def test_base_class_heading_has_no_extends(self):
        packages = load(FIXTURE_inheritance)
        content = to_markdown("Org Chart", packages)
        assert "### Class: Person\n" in content or "### Class: Person\r" in content
