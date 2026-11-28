"""
Ported from legend-engine core_relational ``pureToSQLQuery/tests/testMergeRules.pure``.

Rules for merging the joins of a filter and a projection.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL

_SRC = "pureToSQLQuery/tests/testMergeRules.pure"


MERGE_RULES_SYNONYM_SPECS = FinderSpec(
    finder_name="SynonymFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testToOneJoinTreeNodesForFilterAndProjectMerge", lambda f: f.find_all([f.name(), f.product().name()], f.product().name().eq("Firm C"))),
    ],
)


MERGE_RULES_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testZeroToOneJoinTreeNodesForFilterAndProjectMerge", lambda f: f.find_all([f.legal_name(), f.address().name()], f.address().name().eq("Tokyo"))),
        ported("testToManyJoinTreeNodesForFilterAndProjectDoNotMerge", lambda f: f.find_all([f.legal_name(), f.employees().last_name()], f.employees(lastName="Smith").exists())),
    ],
)


MERGE_RULES_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testToOneJoinTreeNodesForMilestoningFilterAndProjectMerge", f"{_SRC}::testToOneJoinTreeNodesForMilestoningFilterAndProjectMerge",
                    'select "root".name as "productName", "productclassificationtable_0".type as "productClassificationType" from ProductTable as "root" left outer join ProductClassificationTable as "productclassificationtable_0" on ("root".type = "productclassificationtable_0".type and "productclassificationtable_0".from_z <= DATE\'2015-10-16\' and "productclassificationtable_0".thru_z > DATE\'2015-10-16\') where "productclassificationtable_0".type = \'STOCK\' and "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'milestoned or to-many join merging'),
    ],
)


MERGE_RULES_MILESTONING_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testToManyJoinTreeNodesForMilestoningFilterAndProjectDoNotMerge", lambda f: f.find_all("2015-10-16", None, [f.name(), f.synonyms(business_date="2015-10-16").synonym()], f.synonyms(business_date="2015-10-16", synonym="GS-Mod-S1").exists())),
    ],
)
