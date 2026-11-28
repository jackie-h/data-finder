"""
Ported from legend-engine core_relational ``functions/tests/projection/testFunction.pure``.

Projecting several properties, navigating associations and applying functions.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "functions/tests/projection/testFunction.pure"

FUNCTION_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleFunction", lambda f: f.find_all([f.first_name()])),
        ported("testFunctionAndPathOneSide", lambda f: f.find_all([f.last_name(), f.first_name()])),
        ported("testFunctionAndPathOtherSide", lambda f: f.find_all([f.first_name(), f.last_name()])),
        ported("testSimpleFunctionWithToOne", lambda f: f.find_all([f.last_name(), f.address().name()])),
        ported("testSimpleRealFunction", lambda f: f.find_all([f.last_name(), f.first_name() + "|" + f.last_name()])),
        unsupported("testSameBehaviorForNestedAddAndPlus", f"{_SRC}::testSameBehaviorForNestedAddAndPlus",
                    'select "root".quantity + "root".quantity + 3 as "pnl", ("root".quantity + "root".quantity + 3) * 3 as "scaledPnl" from orderTable as "root"',
                    'a property mapped to an expression (a nested add) in its own mapping (simpleRelationalMappingWithNestedAdd)'),
        ported("testFunctionWithMapAndUnaryMinusLegacyTds", lambda f: f.find_all([f.last_name(), (0 - f.age()).alias("negatedAge")])),
        ported("testFunctionWithMapAndMultiplyLegacyTds", lambda f: f.find_all([f.last_name(), (f.age() * 2).alias("doubledAge")])),
        ported("testFunctionWithMapMultiplyingTwoColumns", lambda f: f.find_all([f.last_name(), (f.age() * f.age()).alias("ageSquared")])),
    ],
)

FUNCTION_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleFunctionWithToManyMap", lambda f: f.find_all([f.legal_name(), f.employees().last_name()])),
        ported("testSimpleFunctionWithTwoToManyMap", lambda f: f.find_all([f.legal_name(), f.employees().first_name(), f.employees().last_name()])),
    ],
)

FUNCTION_TRADE_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testAbs", lambda f: f.find_all([f.quantity().abs()], f.quantity() <= 45)),
        ported("testDatePartWithZeroToOne", lambda f: f.find_all([f.settlement_date_time().date().alias("settlementDateTime")], f.id_().is_in([9, 10]))),
        ported("testWeekOfYearWithZeroToOne", lambda f: f.find_all([f.settlement_date_time().week_of_year()], f.id_().is_in([9, 10]))),
        ported("testMonthNumberZeroToOne", lambda f: f.find_all([f.settlement_date_time().month()], f.id_().is_in([9, 10]))),
        ported("testDayOfMonth", lambda f: f.find_all([f.settlement_date_time(), f.settlement_date_time().day()], f.id_().eq(9))),
        ported("testYearZeroToOne", lambda f: f.find_all([f.settlement_date_time().year()], f.id_().is_in([9, 10]))),
        ported("testDateDiffZeroToOne", lambda f: f.find_all([f.date().diff_days(f.settlement_date_time())], f.id_().is_in([9, 10]))),
    ],
)
