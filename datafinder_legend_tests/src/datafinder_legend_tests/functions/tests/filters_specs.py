"""
Ported from legend-engine core_relational ``functions/tests/testFilters.pure``.

Filters before and after a project and a group by. The firm has a class mapping filter, which is a query here.
Mapping: tests/simple_filter_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported

FILTERS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_filter_mapping.md",
    expectations=[
        ported("testFilterBeforeAndAfterGroupBy",
               lambda f: f.find_all([f.first_name().alias("name"), f.age().sum().alias("age")], f.firm().address().name().eq("New York"))
               .group_by(f.first_name()).filter(lambda r: r.name != "Hello")),
        ported("testFilterBeforeAndAfterProject",
               lambda f: f.find_all([f.first_name().alias("name")], f.firm().address().name().eq("New York")).filter(lambda r: r.name != "Hello")),
    ],
)
