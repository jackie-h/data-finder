"""
Ported from legend-engine core_relational ``functions/tests/projection/testFilters.pure`` and ``testFilter.pure``.

Only the Person filters are ported; the Trade, Interaction and mapping-specific tests need model and mapping
features the simple subset does not have. Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES

_FILTERS = "functions/tests/projection/testFilters.pure"
_FILTER = "functions/tests/projection/testFilter.pure"
_SRC = _FILTER

FILTERS_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testGreaterThanWithOptionalProperty", lambda f: f.find_all([f.first_name(), f.age()], f.age() > 30)),
        ported("testGreaterThanWithOptionalPropertyIsEmpty", lambda f: f.find_all([f.first_name(), f.age()], f.age().is_none())),
        ported("testIsNullColumn", lambda f: f.find_all([f.first_name(), f.age()],
                                    (f.age() > 30).and_(f.age().is_none()))),
        ported("testIsNotNullColumn", lambda f: f.find_all([f.first_name(), f.age()],
                                    (f.age() > 30).and_(f.age().is_not_none()))),
        ported("testCompressSQLforINFilter", lambda f: f.find_all([
                   (f.first_name() + " " + f.last_name()).alias("Name"),
                   f.locations().filter(lambda each: each.place().is_in(["Hoboken", "New York"])).place().alias("place"),
                   f.locations().filter(lambda each: each.place().is_in(["Hoboken", "New York"])).censusdate().alias("CD")])),
        ported("testCompressSQLforINFilter2", lambda f: f.find_all([
                   (f.first_name() + " " + f.last_name()).alias("Name"),
                   f.locations().filter(lambda each: each.place().is_in(["New York"])).place().alias("place"),
                   f.locations().filter(lambda each: each.place().is_in(["New York", "Hoboken"])).censusdate().alias("CD")])),
        not_supported("testSavedRootPropogatedCorrectlyThroughFilter", f"{_SRC}::testSavedRootPropogatedCorrectlyThroughFilter",
                    'select "root".LEGALNAME as "firm", "persontable_0".FIRSTNAME as "targetEmployee" from firmTable as "root" left outer join personTable as "persontable_0" on ("root".ID = "persontable_0".FIRMID and "persontable_0".FIRSTNAME = \'Peter\' and "persontable_0".LASTNAME = \'Smith\')',
                    QUALIFIED_PROPERTIES),
    ],
)


FILTERS_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testChainedFiltersProject", lambda f: (lambda hoboken: f.find_all([f.legal_name().alias("firm"), hoboken.place().alias("targetEmployee")]))(
                   f.employees().filter(lambda e: e.last_name().eq("Smith")).locations().filter(lambda o: o.place().eq("Hoboken")))),
    ],
)
