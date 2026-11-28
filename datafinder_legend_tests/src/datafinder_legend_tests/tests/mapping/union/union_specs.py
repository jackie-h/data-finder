"""
Ported from legend-engine core_relational ``tests/mapping/union/testUnion.pure``.

Recorded as unsupported: the finder cannot express these yet.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tests/mapping/union/testUnion.pure"


UNION_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testUnionOfViewsWithFilterInQualifiedProperty", f"{_SRC}::testUnionOfViewsWithFilterInQualifiedProperty",
                    'select "firmextension_1".aggCol as "Employees Last Name" from firmExtension as "root" left outer join (select "firmextension_2".firmId as firmId, listagg("unionalias_0"."PersonExtensionView1lastName_PersonExtensionView2lastName", \',\') as aggCol from firmExtension as "firmextension_2" left outer join (select "root".personId as person, "root".firmId as firm from midTable as "root") as "midtableview1_0" on ("firmextension_2".firmId = "midtableview1_0".firm) inner join (select "root".id as id_0, null as id_1, "root".lastName as "PersonExtensionView1lastName_PersonExtensionView2lastName" from (select "root".ID as id, "root".FIRSTNAME as firstName, "root".LASTNAME as lastName, "root".birthdate as birthdate from PersonExtensionT1 as "root") as "root" union all select null as id_0, "root".id as id_1, "root".lastName as "PersonExtensionView1lastName_PersonExtensionView2lastName" from (select "root".ID as id, "root".FIRSTNAME as firstName, "root".LASTNAME as lastName, "root".birthdate as birthdate from PersonExtensionT2 as "root") as "root") as "unionalias_0" on ("midtableview1_0".person = "unionalias_0".id_0 or "midtableview1_0".person = "unionalias_0".id_1) group by "firmextension_2".firmId) as "firmextension_1" on ("root".firmId = "firmextension_1".firmId)',
                    'union class mappings (Operation_SetImplementation)'),
        unsupported("testUnionOfViewsWithFilterInQualifiedPropertyAndNonOverlappingJoinSequnece", f"{_SRC}::testUnionOfViewsWithFilterInQualifiedPropertyAndNonOverlappingJoinSequnece",
                    'select "firmextension_1".aggCol as "Employees Last Name" from firmExtension as "root" left outer join (select "firmextension_2".firmId as firmId, listagg("unionalias_0"."PersonExtensionView1lastName_PersonExtensionView2lastName", \',\') as aggCol from firmExtension as "firmextension_2" left outer join (select "root".firm as firm_0, null as firm_1, "personextensionview1_0".lastName as "PersonExtensionView1lastName_PersonExtensionView2lastName" from (select "root".personId as person, "root".firmId as firm from midTable as "root") as "root" inner join (select "root".id, "root".firstName, "root".lastName, "root".birthdate from (select "root".ID as id, "root".FIRSTNAME as firstName, "root".LASTNAME as lastName, "root".birthdate as birthdate from PersonExtensionT1 as "root") as "root") as "personextensionview1_0" on ("root".person = "personextensionview1_0".id) union all select null as firm_0, "root".firm as firm_1, "personextensionview2_0".lastName as "PersonExtensionView1lastName_PersonExtensionView2lastName" from (select "root".personId as person, "root".firmId as firm from midTable as "root") as "root" inner join (select "root".id, "root".firstName, "root".lastName, "root".birthdate from (select "root".ID as id, "root".FIRSTNAME as firstName, "root".LASTNAME as lastName, "root".birthdate as birthdate from PersonExtensionT2 as "root") as "root") as "personextensionview2_0" on ("root".person = "personextensionview2_0".id)) as "unionalias_0" on ("firmextension_2".firmId = "unionalias_0".firm_0 or "firmextension_2".firmId = "unionalias_0".firm_1) group by "firmextension_2".firmId) as "firmextension_1" on ("root".firmId = "firmextension_1".firmId)',
                    'union class mappings (Operation_SetImplementation)'),
            ],
)


UNION_FILTER_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/union/union_filter_mapping.md",
    expectations=[
        ported("testSimpleQueryFromWithFilterInMapping", lambda f: f.find_all([f.last_name().alias("Lastname")])),
    ],
)


UNION_SINGLE_PROPERTY_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/union/union_single_property_mapping.md",
    expectations=[
        ported("testUnionWithSinglePropertyMapping", lambda f: f.find_all([f.last_name().alias("name"), f.firm().legal_name().alias("firmName")])),
    ],
)


APPLICATION_SPECS = FinderSpec(
    finder_name="ApplicationFinder",
    mapping_file="tests/mapping/union/union_application_mapping.md",
    expectations=[
        ported("testProjectMappingWithSameColumnsNames", lambda f: f.find_all([f.date().alias("date"), f.applicant().nick_name().alias("applicant.name"), f.firm().nick_name().alias("firm.name")])),
    ],
)


UNION_APPLICATION_EMBEDDED_SPECS = FinderSpec(
    finder_name="ApplicationFinder",
    mapping_file="tests/mapping/union/union_application_embedded_mapping.md",
    expectations=[
        ported("testProjectEmbeddedMappingUnionWithSameColumnsNames", lambda f: f.find_all([f.date().alias("date"), f.applicant().nick_name().alias("applicant.name"), f.firm().nick_name().alias("firm.name")])),
        ported("testProjectEmbeddedMappingUnionWithSameColumnsNamesDeep", lambda f: f.find_all([f.date().alias("date"), f.applicant().address().name().alias("applicant.adress"), f.firm().address().name().alias("firm.address")])),
    ],
)


UNION_TO_UNION_EXTRA_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/union/union_to_union_extra_mapping.md",
    expectations=[
        ported("testUnionToUnionJoinSequenceWithMultipleChildrenInUnionSourceTree", lambda f: f.find_all([f.firm().legal_name().alias("name")], f.firm().legal_name().eq(f.extra_information()))),
    ],
)


UNION_SAME_JOIN_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/union/union_same_join_mapping.md",
    expectations=[
        ported("testProjectAndFilterSamePropertySameJoinInUnion", lambda f: f.find_all([f.last_name().alias("lastName"), f.other_names().alias("otherNames"), f.firm().legal_name().alias("extraInformation"), f.extra_information().alias("firmName")],
                                    f.extra_information().eq("Not Available").and_(f.firm().legal_name().is_not_none()))),
    ],
)
