"""
Ported from legend-engine core_relational ``tds/tests/testTdsRenameColumns.pure``.

Renaming output columns.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder import constant, count_all
from datafinder_legend_tests.legend import ported


RENAME_COLUMNS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testRenameColumns", lambda f: f.find_all([f.first_name().alias("firstName"), constant("Hello").alias("hello")]).extend(**{"First Name": lambda r: r.firstName, "Other": lambda r: r.hello}).select("First Name", "Other")),
        ported("testRenameColumnsAfterGroupBy", lambda f: (lambda g: g.order_by(g["firstName"].ascending()).extend(**{"First Name": lambda r: r.firstName, "People Count": lambda r: r.count}).select("First Name", "People Count"))(f.find_all([f.first_name().alias("firstName"), f.age().alias("age")]).group_by(lambda r: r.firstName).aggregate(count=lambda r: count_all()))),
        ported("testRenameColumnsAfterConcatenate", lambda f: (lambda c: c.extend(**{"First Name": lambda r: r.firstName}).select("First Name"))(f.find_all([f.first_name().alias("firstName")]).concatenate(f.find_all([f.first_name().alias("firstName")]), all=True))),
        ported("testChainedRenameColumns", lambda f: f.find_all([f.first_name().alias("firstName"), constant("Hello").alias("hello")]).extend(first=lambda r: r.firstName, other=lambda r: r.hello).select("first", "other").limit(10)),
    ],
)
