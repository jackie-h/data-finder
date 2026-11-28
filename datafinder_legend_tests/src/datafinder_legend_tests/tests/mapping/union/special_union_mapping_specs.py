"""
Ported from legend-engine core_relational ``tests/mapping/union/testSpecialUnionMapping.pure``.

Special unions: a union of two sets with a filter or a projection over it.
Mapping: tests/mapping/union/union_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported



SPECIAL_UNION_MAPPING_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/union/union_mapping.md",
    expectations=[
        ported("testProject", lambda f: f.find_all([f.last_name()])),
        ported("testFilteredProject", lambda f: f.find_all([f.last_name().alias("lastName")], f.firm().legal_name().eq("Firm X"))),
        ported("testFilteredProjectWithFrom", lambda f: f.find_all([f.last_name().alias("lastName")], f.firm().legal_name().eq("Firm X"))),
        ported("testMultiFilterProject", lambda f: f.find_all([f.last_name().alias("lastName")], f.last_name().starts_with("A").or_(f.last_name().starts_with("T")).and_(f.firm().legal_name().eq("Firm X")))),
        ported("testProjectWithPostTdsOperations", lambda f: f.find_all([f.last_name().alias("lastName")]).distinct().extend(Len=lambda r: r.lastName.length()).group_by(lambda r: r.Len).aggregate(Count=lambda r: r.lastName.count())),
        ported("testFilteredProjectWithPostTdsOperations", lambda f: f.find_all([f.last_name().alias("lastName")], f.firm().legal_name().eq("Firm X")).distinct().extend(Len=lambda r: r.lastName.length()).group_by(lambda r: r.Len).aggregate(Count=lambda r: r.lastName.count())),
        ported("testGroupBy", lambda f: f.find_all([f.firm().legal_name().alias("Firm"), f.last_name().count().alias("EmployeeCount")]).group_by(f.firm().legal_name())),
    ],
)
