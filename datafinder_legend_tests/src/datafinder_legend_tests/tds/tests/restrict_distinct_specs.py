"""
Ported from legend-engine core_relational ``tds/tests/testTDSRestrictDistinct.pure``.

Distinct on a restricted set of columns.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


RESTRICT_DISTINCT_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testRestrictDistinct_JoinCutDown_ProjectFunctions", lambda f: f.find_all([f.first_name()]).distinct()),
        ported("testRestrictDistinct_JoinCutDown_ColumnSpecs", lambda f: f.find_all([f.first_name()]).distinct()),
        ported("testRestrictDistinct_NoOptimization_NotAfterProject", lambda f: f.find_all([f.first_name().alias("firstName"), f.firm().legal_name().alias("firmName")]).limit(1000).select("firstName").distinct()),
        ported("testRestrictDistinct_NoOptimization_NotRestrictFollowedByDistinct", lambda f: (lambda r: r.distinct().order_by(r["firstName"].ascending()))(f.find_all([f.first_name().alias("firstName"), f.firm().legal_name().alias("firmName")]).select("firstName"))),
        ported("testRestrictDistinct_NoJoinCutDown", lambda f: f.find_all([f.firm().legal_name(), f.last_name()]).distinct()),
        ported("testRestrictDistinct_ColumnOrdering", lambda f: f.find_all([f.last_name(), f.first_name()]).distinct()),
        ported("testRestrictDistinct_JoinCutDown_PostTdsOperations", lambda f: (lambda r: r.order_by(r["firstName"].ascending()).aggregate(cnt=lambda r: r.firstName.count()))(
                        f.find_all([f.first_name().alias("firstName"), f.firm().legal_name().alias("firmName")]).select("firstName").distinct().limit(1000))),
    ],
)
