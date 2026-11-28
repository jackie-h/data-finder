"""
Ported from legend-engine core_relational ``tds/tests/testTDSFilter.pure``.

Filters on projected columns, which are filters on the properties here.
Mapping: tests/simple_mapping.md.
"""
from datafinder import constant
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tds/tests/testTDSFilter.pure"

TDS_FILTER_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testFilterTwoExpressions", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.first_name().eq('John').and_(f.last_name().eq('Johnson')))),
        ported("testFilterTwoExpressions_chain", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.first_name().eq('John').and_(f.last_name().eq('Johnson')))),
        ported("testFilterMultipleExpressions1", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.first_name().is_not_none().and_(f.first_name().eq('John'))
                                    .and_(f.last_name().eq('Johnson')))),
        ported("testFilterMultipleExpressions1_chain", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.first_name().is_not_none().and_(f.first_name().eq('John'))
                                    .and_(f.last_name().eq('Johnson')))),
        ported("testFilterBeforeAndFilterAfter", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.last_name().eq('Johnson').and_(f.first_name().eq('John')))),
        ported("testFilterUsingFunction", lambda f: f.find_all([f.first_name(), f.last_name()], f.first_name().starts_with('A'))),
        ported("testFilterMultipleExpressions2", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.first_name().eq('John').and_(f.last_name().eq('Johnson'))
                                    .or_(f.first_name().eq('NotJohn1').and_(f.last_name().eq('NotJohnson1')))
                                    .or_(f.first_name().eq('NotJohn2').and_(f.last_name().eq('NotJohnson2'))))),
        ported("testFilterBeforeWithOrAndFilterAfter", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.last_name().eq('Johnson').or_(f.last_name().eq('Hill'))
                                    .and_(f.first_name().eq('John')))),
        ported("testEvalInFilter", lambda f: f.find_all([f.first_name(), f.last_name()],
                                    f.last_name().eq('Johnson').or_(f.last_name().eq('Hill')))),
        ported("testFirstNotNullFunction", lambda f: f.find_all([f.first_name().alias("firstName")], f.first_name().fill_null("N/A") != "N/A")),
        ported("testFilterOnDynaFunctionColumn", lambda f: f.find_all([f.first_name(), f.last_name().starts_with("J")], f.last_name().starts_with("J"))),
        ported("testSimpleFilter", lambda f: f.find_all([f.first_name()], f.first_name() == "John")),
        ported("testFilterWithStringConcat", lambda f: f.find_all([f.first_name()], (f.first_name() + "A") == "JohnA")),
        unsupported("testFilterOnEnum", f"{_SRC}::testFilterOnEnum",
                    'select "root".NAME as "name", "root".TYPE as "type" from addressTable as "root" where "root".TYPE = 1',
                    'no enumeration properties'),
        ported("testFilterOnDecimal", lambda f: f.find_all([constant(1.0)], constant(1.0).eq(2.0))),
        ported("testInOnColumnInSubselect", lambda f: f.find_all([f.first_name().alias("name"), f.age().alias("age")]).extend(rank=lambda r: r.age.rank(partition_by=[r.name], order_by=[r.age.descending()])).filter(lambda r: r.name.is_in(["John", "Peter"]))),
        ported("testFilterOnRootClassAggValueAfterGroupBy", lambda f: f.find_all([f.age(), f.first_name().join(",")]).group_by(f.age()).having(f.first_name().join(",").contains("John"))),
        ported("testFilterOnAssociatedClassAggValueAfterGroupBy", lambda f: f.find_all([f.age(), f.address().name().join(",")]).group_by(f.age()).having(f.address().name().join(",").contains("Hoboken"))),
        ported("testFilterFollowedByGroupByWithFilterOnRootClass", lambda f: f.find_all([f.age(), f.first_name().join(",")], f.first_name().eq("John")).group_by(f.age()).having(f.first_name().join(",").contains("John"))),
        ported("testFilterOnRootClassAggValueAfterGroupByWithHavingMultipleFilters", lambda f: f.find_all([f.age(), f.first_name().join(",")]).group_by(f.age()).having(f.age() > 20, f.first_name().join(",").contains("John"))),
    ],
)
