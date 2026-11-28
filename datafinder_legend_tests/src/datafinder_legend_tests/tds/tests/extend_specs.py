"""
Ported from legend-engine core_relational ``tds/tests/testTDSExtend.pure``.

Adding columns to a projection.
Mapping: tests/simple_mapping.md.
"""
import datetime

from datafinder import constant, when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tds/tests/testTDSExtend.pure"

EXTEND_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testStringColumn", lambda f: f.find_all([f.first_name(), f.first_name().alias("name_again")])),
        ported("testFunctionOnStringColumn", lambda f: f.find_all([f.first_name(), f.first_name().length()])),
        ported("testStringLiteral", lambda f: f.find_all([f.first_name(), constant("Hello")])),
        ported("testFunctionOnStringLiteral", lambda f: f.find_all([f.first_name().alias("first_name"), constant("Hello").length().alias("hello_length")])),
        ported("testMultipleFunctions", lambda f: f.find_all([f.first_name(), constant("Hello"), f.first_name().length()])),
        ported("testExtendAndExtendAgain", lambda f: f.find_all([f.first_name(), f.first_name().length(), f.first_name().length() * 2])),
        ported("testExtendOnDynaFunctionColumn", lambda f: f.find_all([f.first_name(), f.last_name().upper(), f.last_name().upper().length()])),
        ported("testExtendOnMultiple", lambda f: f.find_all([f.first_name(), f.last_name(), f.first_name().length() + f.last_name().length()])),
        ported("testDateLiteral", lambda f: f.find_all([f.first_name(), constant(datetime.date(2016, 8, 10))])),
        unsupported("testNoopFunctions", f"{_SRC}::testNoopFunctions",
                    'select "root".FIRSTNAME as "firstName", "root".FIRSTNAME as "toOne", "root".FIRSTNAME as "first", null as "castNull", "root".FIRSTNAME as "cast" from personTable as "root"',
                    'a typed null constant ([]->cast(@String)); toOne, first and cast of a column need nothing in the finder, so the column is its own'),
        ported("testFirstNotNullFunction", lambda f: f.find_all([f.first_name(), f.first_name().fill_null("N/A")])),
        ported("testNull", lambda f: f.find_all([f.first_name(), f.first_name().is_none().alias("isNull"),
                                    f.first_name().is_not_none().alias("isNotNull")])),
        ported("testIfWithEmptyExtension", lambda f: f.find_all([f.first_name().alias("firstName"), when(f.first_name().is_not_none()).then(f.first_name()).alias("extended")])),
        ported("testExtendsWithInClause", lambda f: f.find_all([f.first_name().alias("firstName"), f.age().alias("age"), constant(datetime.date(2021, 1, 1)).alias("dt"), (f.age() > 50).alias("ageGreaterThan50")]).extend(stringExtends1=lambda r: r.firstName.is_in(["Peter"]), stringExtends2=lambda r: r.firstName.is_in(["Peter", "John"]), numberExtends=lambda r: r.age.is_in([22, 23]), dateExtends=lambda r: r.dt.is_in([datetime.date(2021, 1, 1), datetime.date(2021, 1, 2)]), booleanExtends=lambda r: r.ageGreaterThan50.is_in([True, False]))),
    ],
)
