"""
Ported from legend-engine core_relational ``functions/tests/projection/testSimple.pure``.

Mapping: tests/simple_mapping.md (Legend ``simpleRelationalMapping``, Person/Firm/Address/Location subset).
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported

_MAPPING = "tests/simple_mapping.md"

_FIRST_NAME = 'select "root".FIRSTNAME as "firstName" from personTable as "root"'
_FIRST_LAST = 'select "root".FIRSTNAME as "firstName", "root".LASTNAME as "lastName" from personTable as "root"'

SIMPLE_PROJECTION_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testAllOneSimpleProperty", lambda f: f.find_all([f.first_name()])),
        ported("testAllOneSimplePropertyWithColsFromFunction", lambda f: f.find_all([f.first_name(), f.last_name()])),
        ported("testAllOneSimplePropertyUsingVariable", lambda f: f.find_all([f.first_name()])),
        ported("testAllOneSimplePropertyUsingVariables", lambda f: f.find_all([f.first_name()])),
        ported("testAllOneSimplePropertyUsingOpenVariables", lambda f: f.find_all([f.first_name()])),
        ported("testAllTwoSimpleProperties", lambda f: f.find_all([f.first_name(), f.last_name()])),
        ported("testAllOneSimplePropertyUsingVariables2", lambda f: f.find_all([f.first_name()])),
    ],
)
