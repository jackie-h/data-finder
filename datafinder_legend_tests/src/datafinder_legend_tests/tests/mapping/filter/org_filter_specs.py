"""
Ported from legend-engine core_relational ``tests/mapping/filter/testFilterMappingTree.pure``.

A class mapped with ``~filter`` is a ``Query`` section here (a ``WHERE``, with the join of a filter through a join as an ``INNER JOIN``).
Legend writes the filter into the select that reads the class, and into the ``ON`` of the joins to its parent; the finder reads the query
as a derived table, so the SQL has a level of select of its own, with the same rows.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported



ORG_FILTER_SPECS = FinderSpec(
    finder_name="OrgFinder",
    mapping_file="tests/mapping/filter/org_filter_mapping.md",
    expectations=[
        ported("testFilterMapping", lambda f: f.find_all([f.id_(), f.name()])),
        ported("testFilterMappingWithProjection", lambda f: f.find_all([f.name()])),
        ported("testFilterMappingWithProjectionOverlapp", lambda f: f.find_all([f.name(), f.parent().name().alias("p_name"), f.parent().parent().name().alias("p_p_name")])),
        ported("testFilterMappingQuery", lambda f: f.find_all([f.id_(), f.name()], f.parent().name().eq("Firm X"))),
    ],
)


ORG_FILTER_JOIN_SPECS = FinderSpec(
    finder_name="OrgFinder",
    mapping_file="tests/mapping/filter/org_filter_join_mapping.md",
    expectations=[
        ported("testFilterMappingWithJoin", lambda f: f.find_all([f.id_(), f.name()])),
        ported("testFilterMappingWithProjectionAndJoin", lambda f: f.find_all([f.name()])),
        ported("testFilterMappingWithProjectionAndJoinAndQuery", lambda f: f.find_all([f.id_(), f.name()], f.parent().name().eq("Firm X"))),
    ],
)
