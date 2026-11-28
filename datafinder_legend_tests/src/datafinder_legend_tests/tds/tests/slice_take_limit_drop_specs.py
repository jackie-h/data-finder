"""
Ported from legend-engine core_relational ``tds/tests/testSliceTakeLimitDrop.pure``.

Limits, offsets and slices on a projection.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


TDS_SLICE_TAKE_LIMIT_DROP_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleLimit", lambda f: f.find_all([f.first_name()]).limit(0)),
        ported("testSimpleTake", lambda f: f.find_all([f.first_name()]).limit(0)),
        ported("testSimpleSlice", lambda f: f.find_all([f.first_name()]).slice(1, 3)),
        ported("testSimpleDrop", lambda f: f.find_all([f.first_name()]).offset(0)),
        ported("testSimpleNestedDrop", lambda f: f.find_all([f.first_name().alias("name")]).offset(5).order_by(f.first_name().ascending())),
        ported("testSimpleNestedDropAfterConcatenate", lambda f: (lambda r: r.order_by(r["name"].ascending()))(f.find_all([f.first_name().alias("name")]).concatenate(f.find_all([f.first_name().alias("name")]), all=True).offset(5))),
        ported("testSimpleNestedTake", lambda f: f.find_all([f.first_name().alias("name")]).limit(5).order_by(f.first_name().ascending())),
        ported("testSimpleNestedTakeAfterConcatenate", lambda f: (lambda r: r.order_by(r["name"].ascending()))(f.find_all([f.first_name().alias("name")]).concatenate(f.find_all([f.first_name().alias("name")]), all=True).limit(5))),
        ported("testSimpleNestedSlice", lambda f: f.find_all([f.first_name().alias("name")]).slice(1, 5).order_by(f.first_name().ascending())),
        ported("testSimpleNestedSliceAfterConcatenate", lambda f: (lambda r: r.order_by(r["name"].ascending()))(f.find_all([f.first_name().alias("name")]).concatenate(f.find_all([f.first_name().alias("name")]), all=True).slice(1, 5))),
    ],
)
