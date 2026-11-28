"""
Ported from legend-engine core_relational ``functions/tests/testExists.pure``.

Recorded as unsupported: the finder cannot express these yet.
Mapping: tests/simple_mapping.md.
"""
from datafinder import when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "functions/tests/testExists.pure"


EXISTS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testExistsWithEmbedded", f"{_SRC}::testExistsWithEmbedded",
                    'select "root".FIRM_LEGALNAME as "name" from (select distinct "person_firm_denorm_1".FIRM_LEGALNAME as FIRM_LEGALNAME, "person_firm_denorm_1".FIRM_ID as FIRM_ID from PERSON_FIRM_DENORM as "person_firm_denorm_1" left outer join (select distinct "person_firm_denorm_3".FIRM_ID from PERSON_FIRM_DENORM as "person_firm_denorm_3" where "person_firm_denorm_3".PERSON_LASTNAME = \'Smith\') as "person_firm_denorm_2" on ("person_firm_denorm_1".FIRM_ID = "person_firm_denorm_2".FIRM_ID) where not "person_firm_denorm_2".FIRM_ID is not null) as "root"',
                    'a class mapping with ~distinct (Firm over the denormalised table), with exists on a to-many step inside it'),
        unsupported("testExistsWithEmbeddedWithPostProcessor", f"{_SRC}::testExistsWithEmbeddedWithPostProcessor",
                    'select "root".FIRM_LEGALNAME as "Name" from (select distinct "person_firm_denorm_1".FIRM_LEGALNAME as FIRM_LEGALNAME, "person_firm_denorm_1".FIRM_ID as FIRM_ID from PERSON_FIRM_DENORM as "person_firm_denorm_1" left outer join (select distinct "person_firm_denorm_3".FIRM_ID from PERSON_FIRM_DENORM as "person_firm_denorm_3" where "person_firm_denorm_3".PERSON_FIRSTNAME = \'John\') as "person_firm_denorm_2" on ("person_firm_denorm_1".FIRM_ID = "person_firm_denorm_2".FIRM_ID) where not "person_firm_denorm_2".FIRM_ID is not null) as "root"',
                    'a class mapping with ~distinct (Firm over the denormalised table), with exists on a to-many step inside it'),
        ported("testAssociationWithProjectionHandlingDups",
               lambda f: f.find_all([f.firm().legal_name().alias("firm")],
                                    f.firm().employees().filter(lambda e: e.locations().place_of_interest().name().eq("Broadway")).exists())),
        unsupported("testExistsForDataType", f"{_SRC}::testExistsForDataType",
                    'select "root".FIRSTNAME as "firstName" from personTable as "root" left outer join (select distinct "othernamestable_1".PERSON_ID from otherNamesTable as "othernamestable_1" where "othernamestable_1".OTHER_NAME = \'abc\') as "othernamestable_0" on ("root".ID = "othernamestable_0".PERSON_ID) where "othernamestable_0".PERSON_ID is not null',
                    'to-many property of primitive values (otherNames, the column OTHER_NAME of otherNamesTable): a property is one value, or a navigation to a class'),
    ],
)


EXISTS_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testMultipleExistsOnSameProperty", lambda f: f.find_all([f.legal_name().alias("name")], f.employees(firstName="Peter").exists())),
        ported("testRepeatedIdenticalExistsOnSamePropertyDoesNotBlowUp", lambda f: f.find_all([f.legal_name().alias("name")], f.employees(firstName="Peter").exists().or_(f.employees(firstName="Peter").exists()).or_(f.employees(firstName="Peter").exists()).or_(f.employees(firstName="Peter").exists()).or_(f.employees(firstName="Peter").exists()).or_(f.employees(firstName="Peter").exists()))),
        ported("testRepeatedIsEmptyInProjectionCaseDoesNotBlowUp", lambda f: f.find_all([f.legal_name().alias("name"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c1"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c2"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c3"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c4"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c5"), when(f.employees().not_exists()).then("none").otherwise("some").alias("c6")])),
        ported("testRepeatedIsEmptyInFilterDoesNotBlowUp", lambda f: f.find_all([f.legal_name().alias("name")], f.employees().not_exists().or_(f.employees().not_exists()).or_(f.employees().not_exists()).or_(f.employees().not_exists()).or_(f.employees().not_exists()).or_(f.employees().not_exists()))),
    ],
)
