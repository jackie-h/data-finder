"""
Ported from legend-engine core_relational ``tests/mapping/groupBy/testGroupBy.pure``.

A class mapped with ``~groupBy`` is a ``Query`` section here (``GROUP BY``, with the aggregate as a column). Legend writes the group by into
the select of the table; the finder reads the query as a derived table, so its SQL has one more level of select, with the same rows.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


GROUP_BY_MAPPING_SPECS = FinderSpec(
    finder_name="PositionFinder",
    mapping_file="tests/mapping/groupBy/group_by_mapping.md",
    expectations=[
        ported("testGroupByMapping", lambda f: f.find_all([f.acct_num(), f.gsn(), f.quantity()])),
        ported("testGroupByMappingWithFilter", lambda f: f.find_all([f.acct_num(), f.gsn(), f.quantity()], f.gsn().eq("YU2EF5"))),
        ported("testGroupByMappingWithFilterOnAggregate", lambda f: f.find_all([f.acct_num(), f.gsn(), f.quantity()], f.quantity() > 0)),
        ported("testGroupByMappingWithFilterOnAggregateWithJoin", lambda f: f.find_all([f.acct_num(), f.gsn(), f.quantity()], (f.quantity() > 8).and_(f.product().description().eq("Gold")))),
        ported("testGroupByMappingWithFilterOnAggregateWithProject", lambda f: f.find_all([f.gsn(), f.quantity()], ((f.quantity() > 100).and_(f.quantity() < 1000)).or_(f.gsn().eq("EA4GNY")))),
        ported("testGroupByMappingProject", lambda f: f.find_all([f.gsn(), f.quantity()]).order_by(f.gsn().ascending())),
        ported("testGroupByMappingProjectWithJoin", lambda f: f.find_all([f.gsn(), f.product().description()]).order_by(f.gsn().ascending())),
    ],
)

GROUP_BY_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="tests/mapping/groupBy/group_by_mapping.md",
    expectations=[
        ported("testGroupByMappingProjectWithGroupByInJoin", lambda f: f.find_all([f.positions().gsn(), f.description()])),
    ],
)


GROUP_BY_FILTER_SPECS = FinderSpec(
    finder_name="PositionFinder",
    mapping_file="tests/mapping/groupBy/group_by_filter_mapping.md",
    expectations=[
        ported("testGroupByMappingProjectWithJoinAndTableFilter", lambda f: f.find_all([f.gsn(), f.product().description()])),
    ],
)


GROUP_BY_TWO_SPECS = FinderSpec(
    finder_name="PositionFinder",
    mapping_file="tests/mapping/groupBy/group_by_two_mapping.md",
    expectations=[
        ported("testGroupByMappingProjectWithMultipleGroupBys", lambda f: f.find_all([f.gsn(), f.product().description()])),
    ],
)

