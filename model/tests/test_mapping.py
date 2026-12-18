"""Tests of mapping.py: class mappings, their property mappings, navigations, unions and the id of a source set."""
import pytest

from model.m3 import Class, Integer, ONE_TO_ONE, PrimitiveType, Property, String, ZERO_TO_MANY
from model.mapping import (
    ClassMapping,
    EmbeddedSetMapping,
    InstanceSetMapping,
    Mapping,
    NavigationPropertyMapping,
    PropertyMapping,
    UnionMapping,
)


# --- from test_mapping.py

def _simple_class(name: str) -> Class:
    return Class(name, [Property("Id", "id", Integer, ONE_TO_ONE)], None)


class TestMappingDuplicateClassValidation:

    def test_duplicate_class_raises(self):
        cls = _simple_class("Account")
        cm1 = ClassMapping(cls, [])
        cm2 = ClassMapping(cls, [])
        with pytest.raises(ValueError, match="Class 'Account' is mapped more than once"):
            Mapping("TestMapping", [cm1, cm2])

    def test_duplicate_class_by_name_raises(self):
        cls1 = _simple_class("Account")
        cls2 = _simple_class("Account")
        cm1 = ClassMapping(cls1, [])
        cm2 = ClassMapping(cls2, [])
        with pytest.raises(ValueError, match="Class 'Account' is mapped more than once"):
            Mapping("TestMapping", [cm1, cm2])

    def test_distinct_classes_allowed(self):
        cm1 = ClassMapping(_simple_class("Account"), [])
        cm2 = ClassMapping(_simple_class("Trade"), [])
        mapping = Mapping("TestMapping", [cm1, cm2])
        assert len(mapping.mappings) == 2

    def test_single_class_allowed(self):
        cm = ClassMapping(_simple_class("Account"), [])
        mapping = Mapping("TestMapping", [cm])
        assert len(mapping.mappings) == 1

    def test_error_message_includes_mapping_name(self):
        cls = _simple_class("Trade")
        cm1 = ClassMapping(cls, [])
        cm2 = ClassMapping(cls, [])
        with pytest.raises(ValueError, match="mapping 'FinanceMapping'"):
            Mapping("FinanceMapping", [cm1, cm2])


# --- from test_instance_set_mapping.py
# An instance set mapping is a class mapped by the mappings of its properties, with an id: the common part of a class mapping and an embedded one. It is abstract.

_FIRM = Class("Firm", [Property("Name", "name", PrimitiveType("String"), ONE_TO_ONE)], None)


def test_an_instance_set_mapping_is_abstract():
    with pytest.raises(TypeError, match="abstract"):
        InstanceSetMapping(_FIRM, [], "Firm")  # pyright: ignore[reportAbstractUsage]


def test_a_class_mapping_and_an_embedded_set_mapping_are_instance_set_mappings_and_neither_is_the_other():
    firm = ClassMapping(_FIRM, [])
    embedded = EmbeddedSetMapping(_FIRM, [], "Trade_firm")
    assert isinstance(firm, InstanceSetMapping) and isinstance(embedded, InstanceSetMapping)
    assert not isinstance(embedded, ClassMapping) and not isinstance(firm, EmbeddedSetMapping)
    assert isinstance(UnionMapping(_FIRM, [ClassMapping(_FIRM, [], id="a"), ClassMapping(_FIRM, [], id="b")], []), ClassMapping)


def test_they_share_the_class_the_property_mappings_and_the_id():
    name = PropertyMapping(_FIRM.properties["name"], object(), "Firm")
    firm = ClassMapping(_FIRM, [name])
    embedded = EmbeddedSetMapping(_FIRM, [PropertyMapping(_FIRM.properties["name"], object(), "Trade_firm")], "Trade_firm")
    assert (firm.clazz, list(firm.property_mappings), firm.id) == (_FIRM, [name], "Firm")  # the id is the class unless it is given another
    assert (embedded.clazz, embedded.id) == (_FIRM, "Trade_firm") and len(embedded.property_mappings) == 1


def test_only_a_class_mapping_has_milestoning():
    assert ClassMapping(_FIRM, []).milestone_mapping is None
    assert not hasattr(EmbeddedSetMapping(_FIRM, [], "Trade_firm"), "milestone_mapping")


# --- from test_navigation_mapping.py
# A property whose type is a class is mapped by a NavigationPropertyMapping, which says the set it reaches as well as the one it starts from; a property that holds a
# value is mapped by a PropertyMapping, which has no target.

_STRING = PrimitiveType("String")


def _classes():
    person = Class("Person", [Property("Name", "name", _STRING, ONE_TO_ONE)], None)
    firm = Class("Firm", [Property("Name", "name", _STRING, ONE_TO_ONE)], None)
    firm.properties["employees"] = Property("Employees", "employees", person, ZERO_TO_MANY)
    return firm, person


def test_a_property_mapping_has_a_source_and_no_target_and_a_navigation_has_both():
    firm, _ = _classes()
    value = PropertyMapping(firm.properties["name"], object(), "Firm")
    assert not hasattr(value, "target_set_id")
    with pytest.raises(TypeError):
        NavigationPropertyMapping(firm.properties["employees"], object(), "Firm")  # pyright: ignore[reportCallIssue]
    navigation = NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "Person")
    assert isinstance(navigation, PropertyMapping) and (navigation.source_set_id, navigation.target_set_id) == ("Firm", "Person")


def test_a_navigation_reaches_the_class_mapping_of_the_class_it_is_typed_by():
    firm, person = _classes()
    Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "Person")]), ClassMapping(person, [])])
    with pytest.raises(ValueError, match="the property employees of Firm reaches 'Other', but the class mapping of Person is 'Person'"):
        Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "Other")]), ClassMapping(person, [])])


def test_a_navigation_to_a_class_that_is_not_mapped_reaches_the_class():
    firm, _ = _classes()
    with pytest.raises(ValueError, match="the property employees of Firm reaches 'Other', but Person has no class mapping, so it can only be 'Person'"):
        Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "Other")])])
    Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "Person")])])


def test_a_navigation_to_a_union_reaches_one_of_its_sets():
    firm, person = _classes()
    people = UnionMapping(person, [ClassMapping(person, [], id="staff"), ClassMapping(person, [], id="contractors")], [])
    Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", "staff")]), people])
    for wrong in ("Person", "nope"):
        with pytest.raises(ValueError, match=r"the property employees of Firm reaches '%s', which is not a set of Person \(staff, contractors\)" % wrong):
            Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], object(), "Firm", wrong)]), people])


def test_a_property_that_is_typed_by_a_class_is_mapped_as_a_navigation_and_one_that_is_not_is_not():
    firm, person = _classes()
    with pytest.raises(ValueError, match="the property employees of Firm is typed by a class: it is mapped by a NavigationPropertyMapping"):
        Mapping("m", [ClassMapping(firm, [PropertyMapping(firm.properties["employees"], object(), "Firm")]), ClassMapping(person, [])])
    with pytest.raises(ValueError, match="the property name of Firm is not typed by a class: it is not mapped by a NavigationPropertyMapping"):
        Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["name"], object(), "Firm", "Person")]), ClassMapping(person, [])])


def test_a_navigation_that_is_mapped_in_the_row_reaches_the_embedded_set_mapping():
    """The embedded mapping has an id of its own, which the property mappings in it start from."""
    firm, person = _classes()
    embedded = EmbeddedSetMapping(person, [PropertyMapping(person.properties["name"], object(), "Firm_employees")], "Firm_employees")
    Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], embedded, "Firm", "Firm_employees")]), ClassMapping(person, [])])
    with pytest.raises(ValueError, match="reaches 'Person', but it is mapped by the embedded class mapping 'Firm_employees'"):
        Mapping("m", [ClassMapping(firm, [NavigationPropertyMapping(firm.properties["employees"], embedded, "Firm", "Person")]), ClassMapping(person, [])])
    with pytest.raises(ValueError, match="the property name of Person embedded as Firm_employees has the source set id 'Person', not 'Firm_employees'"):
        EmbeddedSetMapping(person, [PropertyMapping(person.properties["name"], object(), "Person")], "Firm_employees")


# --- from test_source_set_id.py
# Every class mapping has an id, and every property mapping the id of the class mapping it belongs to: its source set id.

def _firm():
    return Class("Firm", [Property("Name", "name", _STRING, ONE_TO_ONE)], None)


def test_a_property_mapping_needs_its_source_set_id():
    firm = _firm()
    with pytest.raises(TypeError):
        PropertyMapping(firm.properties["name"], object())  # pyright: ignore[reportCallIssue]
    assert PropertyMapping(firm.properties["name"], object(), "Firm").source_set_id == "Firm"


def test_a_class_mapping_has_an_id_that_is_its_class_unless_it_is_given_one():
    firm = _firm()
    assert ClassMapping(firm, []).id == "Firm"
    assert ClassMapping(firm, [], id="big").id == "big"
    assert UnionMapping(firm, [ClassMapping(firm, [], id="a"), ClassMapping(firm, [], id="b")], []).id == "Firm"


def test_a_property_mapping_is_the_source_set_of_the_class_mapping_it_belongs_to():
    firm = _firm()
    name = PropertyMapping(firm.properties["name"], object(), "Firm")
    assert Mapping("m", [ClassMapping(firm, [name])]).mappings[0].property_mappings == [name]
    with pytest.raises(ValueError, match="the property name of Firm has the source set id 'Other', but the class mapping it belongs to is 'Firm'"):
        Mapping("m", [ClassMapping(firm, [PropertyMapping(firm.properties["name"], object(), "Other")])])


def test_the_properties_of_a_set_are_its_own_and_those_of_a_union_are_the_unions():
    firm = _firm()
    a = ClassMapping(firm, [PropertyMapping(firm.properties["name"], object(), "a")], id="a")
    b = ClassMapping(firm, [PropertyMapping(firm.properties["name"], object(), "b")], id="b")
    Mapping("m", [UnionMapping(firm, [a, b], [PropertyMapping(firm.properties["name"], object(), "Firm")])])
    wrong = ClassMapping(firm, [PropertyMapping(firm.properties["name"], object(), "b")], id="a")
    with pytest.raises(ValueError, match="the property name of Firm has the source set id 'b', but the class mapping it belongs to is 'a'"):
        Mapping("m", [UnionMapping(firm, [wrong, b], [PropertyMapping(firm.properties["name"], object(), "Firm")])])
    with pytest.raises(ValueError, match="the property name of Firm has the source set id 'a', but the class mapping it belongs to is 'Firm'"):
        Mapping("m", [UnionMapping(firm, [a, b], [PropertyMapping(firm.properties["name"], object(), "a")])])


def test_the_ids_of_the_class_mappings_and_the_sets_are_all_different():
    firm, person = _firm(), Class("Person", [], None)
    with pytest.raises(ValueError, match="the id 'big' is the id of more than one class mapping"):
        Mapping("m", [ClassMapping(firm, [], id="big"), ClassMapping(person, [], id="big")])
    with pytest.raises(ValueError, match="the id 'Person' is the id of more than one class mapping"):
        Mapping("m", [UnionMapping(firm, [ClassMapping(firm, [], id="Person"), ClassMapping(firm, [], id="b")], []), ClassMapping(person, [])])


# --- from test_union_mapping.py
# A class that is the union of sets: every set has an id of its own, and a navigation between classes that have sets says the set it starts from and the set it reaches.

def _set(clazz, set_id):
    return ClassMapping(clazz, [], id=set_id)


def _navigation(firm, source, target="Person"):
    return NavigationPropertyMapping(firm.properties["employees"], object(), source, target)


def test_a_union_needs_its_sets_each_to_have_an_id_and_the_ids_to_differ():
    firm, _ = _classes()
    with pytest.raises(ValueError, match="every set of Firm needs an id"):
        UnionMapping(firm, [_set(firm, "big"), _set(firm, None)], [])
    with pytest.raises(ValueError, match="the sets of Firm have the id 'big' twice"):
        UnionMapping(firm, [_set(firm, "big"), _set(firm, "big")], [])
    with pytest.raises(ValueError, match="a union of sets has at least two sets"):
        UnionMapping(firm, [_set(firm, "big")], [])


def test_a_navigation_from_a_union_says_which_of_its_sets_it_starts_from():
    firm, person = _classes()
    union = UnionMapping(firm, [_set(firm, "big"), _set(firm, "small")], [_navigation(firm, "Firm")])
    with pytest.raises(ValueError, match=r"'Firm' is not a set of Firm \(big, small\): the property employees of Firm starts from one of them"):
        Mapping("m", [union, ClassMapping(person, [])])
    union = UnionMapping(firm, [_set(firm, "big"), _set(firm, "small")], [_navigation(firm, "nope")])
    with pytest.raises(ValueError, match="'nope' is not a set of Firm"):
        Mapping("m", [union, ClassMapping(person, [])])


def test_a_navigation_from_a_class_that_is_not_a_union_starts_from_its_class_mapping():
    firm, person = _classes()
    Mapping("m", [ClassMapping(firm, [_navigation(firm, "Firm")]), ClassMapping(person, [])])
    with pytest.raises(ValueError, match="the property employees of Firm has the source set id 'big', but the class mapping it belongs to is 'Firm'"):
        Mapping("m", [ClassMapping(firm, [_navigation(firm, "big")]), ClassMapping(person, [])])


def test_a_navigation_to_a_union_reaches_one_of_its_sets_and_to_a_class_that_is_not_one_it_reaches_the_class():
    firm, person = _classes()
    people = UnionMapping(person, [_set(person, "staff"), _set(person, "contractors")], [])
    with pytest.raises(ValueError, match=r"the property employees of Firm reaches 'Person', which is not a set of Person \(staff, contractors\)"):
        Mapping("m", [ClassMapping(firm, [_navigation(firm, "Firm")]), people])
    with pytest.raises(ValueError, match="'nope', which is not a set of Person"):
        Mapping("m", [ClassMapping(firm, [_navigation(firm, "Firm", "nope")]), people])
    with pytest.raises(ValueError, match="reaches 'staff', but the class mapping of Person is 'Person'"):
        Mapping("m", [ClassMapping(firm, [_navigation(firm, "Firm", "staff")]), ClassMapping(person, [])])


def test_a_navigation_between_sets_that_names_real_sets_is_accepted():
    firm, person = _classes()
    firms = UnionMapping(firm, [_set(firm, "big"), _set(firm, "small")], [_navigation(firm, "big", "staff"), _navigation(firm, "small", "contractors")])
    people = UnionMapping(person, [_set(person, "staff"), _set(person, "contractors")], [])
    assert len(Mapping("m", [firms, people]).mappings) == 2


def test_a_property_that_is_not_a_navigation_is_mapped_without_a_target_set_id():
    firm, person = _classes()
    name = PropertyMapping(firm.properties["name"], object(), "Firm")
    Mapping("m", [UnionMapping(firm, [_set(firm, "big"), _set(firm, "small")], [name]), ClassMapping(person, [])])
