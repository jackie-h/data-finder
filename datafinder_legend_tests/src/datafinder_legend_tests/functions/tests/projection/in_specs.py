"""
Ported from legend-engine core_relational ``functions/tests/projection/testIn.pure``.

Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES

_SRC = "functions/tests/projection/testIn.pure"

_IN_JOHN_PETER = (
    'select "root".LASTNAME as "lastName" from personTable as "root" '
    "where \"root\".FIRSTNAME in ('John', 'Peter')"
)
_DEEP_IN = (
    'select "root".LASTNAME as "lastName" from personTable as "root" '
    'left outer join firmTable as "firmtable_0" on ("firmtable_0".ID = "root".FIRMID) '
    'left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "firmtable_0".ADDRESSID) '
    "where \"addresstable_0\".NAME in ('New York', 'Tokyo')"
)
_NOT_IN = (
    'select "root".LASTNAME as "lastName" from personTable as "root" '
    "where not \"root\".FIRSTNAME in ('John', 'Peter') or \"root\".FIRSTNAME is null"
)

IN_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testIn", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        ported("testContains", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        ported("testDeepIn", lambda f: f.find_all([f.last_name()], f.firm().address().name().is_in(["New York", "Tokyo"]))),
        ported("testDeepContains", lambda f: f.find_all([f.last_name()], f.firm().address().name().is_in(["New York", "Tokyo"]))),
        ported("testNotIn", lambda f: f.find_all([f.last_name()], f.first_name().is_not_in(["John", "Peter"]))),
        ported("testNotContains", lambda f: f.find_all([f.last_name()], f.first_name().is_not_in(["John", "Peter"]))),
        ported("testDeepInWithMultipleProject", lambda f: f.find_all([f.last_name(), f.first_name()], f.firm().address().name().is_in(["New York", "Tokyo"]))),
        ported("testDeepContainsWithMultipleProject", lambda f: f.find_all([f.last_name(), f.first_name()], f.firm().address().name().is_in(["New York", "Tokyo"]))),
        ported("testInWithOneValue", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John"]))),
        ported("testContainsWithOneValue", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John"]))),
        ported("testInWithVariables", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        ported("testContainsWithVariables", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        ported("testInWithListVariable", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        ported("testContainsWithListVariable", lambda f: f.find_all([f.last_name()], f.first_name().is_in(["John", "Peter"]))),
        not_supported("testInWithDynaFunction", f"{_SRC}::testInWithDynaFunction",
                    'select "root".ID as "id", case when "root".active = \'Y\' then \'true\' else \'false\' end as "active" from interactionTable as "root" where case when "root".active = \'Y\' then \'true\' else \'false\' end in (\'false\', \'something\') and "root".ID = 4',
                    QUALIFIED_PROPERTIES + ' Also: Interaction is not in the model, and its active flag is a derived property'),
        not_supported("testQualifierWithInThroughJoin", f"{_SRC}::testQualifierWithInThroughJoin",
                    'select "accounttable_0".name as "name", case when "accounttable_0".name in (\'Account 1\', \'Account 2\') then \'A\' else \'B\' end as "cat" from tradeTable as "root" left outer join accountTable as "accounttable_0" on ("root".accountID = "accounttable_0".ID) where "root".ID = 10 or "root".ID = 11',
                    QUALIFIED_PROPERTIES),
    ],
)
