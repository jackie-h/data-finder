"""
Ported from legend-engine core_relational ``tests/query/testView.pure``.

A class mapped through a database view, which is a ``Query`` section of the mapping (tests/view/).
Mapping: tests/view/view_with_joins_mapping.md and tests/view/view_distinct_address_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES

_SRC = "tests/query/testView.pure"

VIEW_WITH_JOINS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/view/view_with_joins_mapping.md",
    expectations=[
        ported("testViewWithJoinsAndDistinct", lambda f: f.find_all([f.first_name().alias("firstname")])),
    ],
)

VIEW_DISTINCT_ADDRESS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/view/view_distinct_address_mapping.md",
    expectations=[
        ported("testDistinctOnlyIncludesTopLevelColumns",
               lambda f: f.find_all([f.first_name().alias("firstName"), f.address().name().alias("address")], f.first_name().eq("John"))),
    ],
)

VIEW_QUALIFIED_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        not_supported("testViewPropertyFilterWithPrimaryKey", f"{_SRC}::testViewPropertyFilterWithPrimaryKey",
                      'select "dept_2".name as "Category" from (select "root".OrgId as OrgId, "root".name as name from (select "root".OrgId as OrgId, "root".name as name from Org as "root") as "root") as "root" left outer join (select "orgviewonview_2".OrgId as OrgId, "branch_0".name as name_1, "branch_1".name as name from (select "root".OrgId as OrgId, "root".name as name from (select "root".OrgId as OrgId, "root".name as name from Org as "root") as "root") as "orgviewonview_2" left outer join Dept as "dept_0" on ("orgviewonview_2".name = "dept_0".name) inner join Branch as "branch_0" on ("dept_0".id = "branch_0".branchId) left outer join Dept as "dept_1" on ("orgviewonview_2".name = "dept_1".name) inner join Branch as "branch_1" on ("dept_1".id = "branch_1".branchId)) as "orgviewonview_1" on ("root".OrgId = "orgviewonview_1".OrgId) left outer join (select "dept_3".name as name_1, "branch_2".name as name from Dept as "dept_3" inner join Branch as "branch_2" on ("dept_3".id = "branch_2".branchId)) as "dept_2" on ("root".name = "dept_2".name_1) where case when 1 = 1 then case when "orgviewonview_1".name_1 is null then \'\' else \'A\' end when "orgviewonview_1".name is null then \'\' else \'B\' end = \'A\'',
                      QUALIFIED_PROPERTIES),
    ],
)
