"""
Ported from legend-engine core_relational ``functions/tests/testSliceTakeLimitDrop.pure``.

Limits, in the order the operations are applied.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


SLICE_TAKE_LIMIT_DROP_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testFilterLimitInSequence", lambda f: f.find_all([f.first_name(), f.last_name(), f.age()], f.age() > 30).limit(2)),
        ported("testLimitFilterInSequence", lambda f: f.find_all([f.first_name().alias("firstName"), f.last_name().alias("lastName"), f.age().alias("age")]).limit(1).filter(lambda r: r.age > 25)),
    ],
)
