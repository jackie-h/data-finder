"""
Ported from legend-engine core_relational ``tests/mapping/selfJoin/selfJoin.pure``.

Org is every row of one table, and its parent is a row of the same table (a self join, with no filter).
Mapping: tests/mapping/selfJoin/self_join_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported

_SRC = "tests/mapping/selfJoin/selfJoin.pure"


SELF_JOIN_SPECS = FinderSpec(
    finder_name="OrgFinder",
    mapping_file="tests/mapping/selfJoin/self_join_mapping.md",
    expectations=[
        ported("testSelfJoinPropertyMappingOverlap", lambda f: f.find_all([f.name(), f.parent().name().alias("p_name"), f.parent().parent().name().alias("p_p_name")])),
        ported("testSelfJoinPropertyMappingWithDynaFunction", lambda f: f.find_all([f.name().alias("orgName"), f.parent().parent().parent().name().alias("3rd parent"), f.parent().parent().parent().parent().name().alias("4th parent"), f.parent().parent().parent().parent().name().is_none().and_(f.parent().parent().parent().name().is_none()).alias("dyna operation")])),
    ],
)
