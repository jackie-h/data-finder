"""
Ported from legend-engine core_relational ``tds/tests/testTDSWindowColumn.pure``.

A window function before and after a distinct.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported

T_D_S_WINDOW_COLUMN_SPECS = FinderSpec(
    finder_name="InteractionFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testDistinctBeforeWindowFunction",
               lambda f: f.find_all([f.source().first_name().alias("source"), f.target().first_name().alias("target")]).distinct()
               .extend(testCol1=lambda r: r.target.count().over(partition_by=[r.source]))),
        ported("testDistinctAfterWindowFunction",
               lambda f: f.find_all([f.source().first_name().alias("source"), f.target().first_name().alias("target")])
               .extend(testCol1=lambda r: r.target.count().over(partition_by=[r.source])).distinct()),
    ],
)
