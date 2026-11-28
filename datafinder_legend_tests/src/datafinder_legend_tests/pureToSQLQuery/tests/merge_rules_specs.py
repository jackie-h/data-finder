"""
Ported from legend-engine core_relational ``pureToSQLQuery/tests/testMergeRules.pure``.

Rules for merging the joins of a filter and a projection.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL



def _classification_filtered_and_projected(f):
    """The classification at one date is filtered and projected: the one navigation is one join."""
    classification = f.classification(business_date="2015-10-16")
    return f.find_all("2015-10-16", None, [f.name().alias("productName"), classification.type_().alias("productClassificationType")],
                      classification.type_().eq("STOCK"))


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


MERGE_RULES_MILESTONING_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testToOneJoinTreeNodesForMilestoningFilterAndProjectMerge", _classification_filtered_and_projected),
        ported("testToManyJoinTreeNodesForMilestoningFilterAndProjectDoNotMerge", lambda f: f.find_all("2015-10-16", None, [f.name(), f.synonyms(business_date="2015-10-16").synonym()], f.synonyms(business_date="2015-10-16", synonym="GS-Mod-S1").exists())),
    ],
)
