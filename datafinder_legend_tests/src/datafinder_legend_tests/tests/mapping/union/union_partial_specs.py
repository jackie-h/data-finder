"""
Ported from legend-engine core_relational ``tests/mapping/union/testUnionPartial.pure``.

Recorded as unsupported: the finder cannot express these yet.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tests/mapping/union/testUnionPartial.pure"


UNION_PARTIAL_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testPartialUnionMappingOfSubTypePrimitiveProperties_MappingToColumn", f"{_SRC}::testPartialUnionMappingOfSubTypePrimitiveProperties_MappingToColumn",
                    'select "unionBase"."PersonSet1lastName_s1_PersonSet1lastName_s1" as "lastName", "unionBase"."PersonSet1lastName_s1___SQLNULL__" as "ext1LastName", "unionBase"."__SQLNULL___PersonSet1lastName_s1" as "ext2LastName" from (select "root".ID as "pk_0_0", null as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", "root".lastName_s1 as "PersonSet1lastName_s1___SQLNULL__", null as "__SQLNULL___PersonSet1lastName_s1" from PersonSet1 as "root" union all select null as "pk_0_0", "root".ID as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", null as "PersonSet1lastName_s1___SQLNULL__", "root".lastName_s1 as "__SQLNULL___PersonSet1lastName_s1" from PersonSet1 as "root") as "unionBase"',
                    'subtype classes (PersonBase, PersonExt1 and PersonExt2) mapped in a union, with a column null for the sets that do not have the property'),
        unsupported("testPartialUnionMappingOfSubTypePrimitiveProperties_MappingToRelationalOperation", f"{_SRC}::testPartialUnionMappingOfSubTypePrimitiveProperties_MappingToRelationalOperation",
                    'select "unionBase"."PersonSet1lastName_s1_PersonSet1lastName_s1" as "lastName", "unionBase"."toUpper_PersonSet1lastName_s1___SQLNULL__" as "ext1LastName", "unionBase"."__SQLNULL___toUpper_PersonSet1lastName_s1" as "ext2LastName" from (select "root".ID as "pk_0_0", null as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", upper("root".lastName_s1) as "toUpper_PersonSet1lastName_s1___SQLNULL__", null as "__SQLNULL___toUpper_PersonSet1lastName_s1" from PersonSet1 as "root" union all select null as "pk_0_0", "root".ID as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", null as "toUpper_PersonSet1lastName_s1___SQLNULL__", upper("root".lastName_s1) as "__SQLNULL___toUpper_PersonSet1lastName_s1" from PersonSet1 as "root") as "unionBase"',
                    'subtype classes (PersonBase, PersonExt1 and PersonExt2) mapped in a union, with a column null for the sets that do not have the property'),
        unsupported("testPartialUnionMappingOfSubTypePrimitiveProperties_EmbeddedMapping", f"{_SRC}::testPartialUnionMappingOfSubTypePrimitiveProperties_EmbeddedMapping",
                    'select "unionBase"."PersonSet1lastName_s1_PersonSet1lastName_s1" as "lastName", "unionBase"."PersonSet1AddressSet1_ADDRESSIDAddressSet1name___SQLNULL__" as "ext1Address", "unionBase"."__SQLNULL___PersonSet1AddressSet1_ADDRESSIDAddressSet1name" as "ext2Address" from (select "root".ID as "pk_0_0", null as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", "addressset1_0".name as "PersonSet1AddressSet1_ADDRESSIDAddressSet1name___SQLNULL__", null as "__SQLNULL___PersonSet1AddressSet1_ADDRESSIDAddressSet1name" from PersonSet1 as "root" left outer join AddressSet1 as "addressset1_0" on ("root".ADDRESSID = "addressset1_0".ID) union all select null as "pk_0_0", "root".ID as "pk_0_1", "root".lastName_s1 as "PersonSet1lastName_s1_PersonSet1lastName_s1", null as "PersonSet1AddressSet1_ADDRESSIDAddressSet1name___SQLNULL__", "addressset1_1".name as "__SQLNULL___PersonSet1AddressSet1_ADDRESSIDAddressSet1name" from PersonSet1 as "root" left outer join AddressSet1 as "addressset1_1" on ("root".ADDRESSID = "addressset1_1".ID)) as "unionBase"',
                    'subtype classes (PersonBase, PersonExt1 and PersonExt2) mapped in a union, with a column null for the sets that do not have the property'),
    ],
)

UNION_PARTIAL_ADDRESS_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/mapping/union/union_partial_address_mapping.md",
    expectations=[
        ported("testPartialUnionAtNestedPropertyWithManyPropertyMappings_AddressIdKey", lambda f: f.find_all([f.legal_name().alias("firmName"), f.employees().last_name().alias("employeeName"), f.employees().address().name().alias("addressName")])),
    ],
)


UNION_PARTIAL_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/mapping/union/union_partial_firm_key_mapping.md",
    expectations=[
        ported("testPartialUnionAtNestedPropertyWithManyPropertyMappings_FirmIdKey_Unmapped", lambda f: f.find_all([f.legal_name().alias("firmName"), f.employees().last_name().alias("employeeName"), f.employees().address().name().alias("addressName")])),
        ported("testPartialUnionAtNestedPropertyWithManyPropertyMappings_FirmIdKey_Mapped", lambda f: f.find_all([f.legal_name().alias("firmName"), f.employees().last_name().alias("employeeName"), f.employees().address().name().alias("addressName")])),
    ],
)
