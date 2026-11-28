"""
Ported from legend-engine core_relational ``functions/tests/projection/testAssociationToOne.pure``.

Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


ASSOCIATION_TO_ONE_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testAssociationToOne", lambda f: f.find_all([f.first_name(), f.firm().legal_name()])),
        ported("testAssociationToOneWithQuery", lambda f: f.find_all([f.first_name(), f.firm().legal_name()],
                                    f.firm().legal_name().eq("Firm X"))),
        ported("testTwoAssociationsToOneBranchWithQuery", lambda f: f.find_all([f.last_name(), f.firm().legal_name(), f.address().name()],
                                    f.firm().legal_name().eq("Firm X").and_(f.address().name().eq("Hoboken")))),
    ],
)
