"""
Ported from legend-engine core_relational ``functions/tests/testModelGroupBy.pure``.

Grouping on the model.
Mapping: tests/simple_mapping.md.
"""
from datafinder import constant, count_all, when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST, TYPED_DATE_LITERAL
import datetime

_SRC = "functions/tests/testModelGroupBy.pure"

MODEL_GROUP_BY_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testGroupByOnRootLevelPrimitiveAttributeWithNoJoinAndFilter", lambda f: f.find_all([f.date(), f.quantity().sum()], f.date().eq(datetime.date(2014, 12, 1))).group_by(f.date())),
        ported("testUsingAFunctionInTheMapLambdaAndAMultiplyInTheAggregation", lambda f: f.find_all([f.product().name(), when(f.product().name().ends_with("X").or_(f.product().name().ends_with("C"))).then(f.quantity()).otherwise(0.0).sum() * 2]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testUsingAnAssociationInTheMapFunction", lambda f: f.find_all([f.product().name(), when(f.account().name().starts_with("Account 1")).then(f.quantity()).otherwise(0.0).sum() * 2]).group_by(f.product().name()).order_by(f.product().name().descending())),
        unsupported("testUniqueValueOnly1", f"{_SRC}::testUniqueValueOnly1",
                    'select "producttable_0".NAME as "prodName", count(distinct("root".quantity)) as "count", case when count(distinct("root".quantity)) = 1 then max("root".quantity) else null end as "uniqueValue" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) where "producttable_0".NAME = \'Firm C\' and "root".quantity = cast(45.0 as float) group by "prodName"',
                    'no uniqueValueOnly aggregation'),
        unsupported("testUniqueValueOnly2", f"{_SRC}::testUniqueValueOnly2",
                    'select "producttable_0".NAME as "prodName", count(distinct("root".quantity)) as "count", case when count(distinct("root".quantity)) = 1 then max("root".quantity) else -1 end as "uniqueValue" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) where "producttable_0".NAME = \'Firm C\' and "root".quantity = cast(45.0 as float) group by "prodName"',
                    'no uniqueValueOnly aggregation'),
        unsupported("testObjectLevelGroupByWTDSLevelGroupByWTDSExtend", f"{_SRC}::testObjectLevelGroupByWTDSLevelGroupByWTDSExtend",
                    'select "persontable_0"."FirstName" as "FirstName", "persontable_0"."Case Column" as "Case Column", listagg("LastName", \',\') as "Joined Last Name" from (select "root".FIRSTNAME as "FirstName", "root".LASTNAME as "LastName", "firmtable_0".LEGALNAME as "FirmName", avg(1.0 * "root".AGE) as "Average Age 1", case when avg(1.0 * "root".AGE) < 10 then 10 else avg(1.0 * "root".AGE) * cast(0.9 as float) end as "Case Column" from personTable as "root" left outer join firmTable as "firmtable_0" on ("firmtable_0".ID = "root".FIRMID) group by "FirstName", "LastName", "FirmName" having "firmtable_0".LEGALNAME = \'Firm X\') as "persontable_0" group by "FirstName", "Case Column"',
                    'a group by over a group by and extend is nested in subselects'),
        unsupported("testReprocessGroupByAlias", f"{_SRC}::testReprocessGroupByAlias",
                    'select "salespersontable_0".lastName as "last name", "salespersontable_0".firm_name as "legal name", sum("root".quantity) as "quantity" from orderTable as "root" left outer join (select "salespersontable_0".ACCOUNT_ID as ACCOUNT_ID, "personfirmview_0".lastName as lastName, "personfirmview_0".firm_name as firm_name from salesPersonTable as "salespersontable_0" inner join (select "root".ID as PERSON_ID, "root".LASTNAME as lastName, "firmtable_0".LEGALNAME as firm_name from personTable as "root" left outer join firmTable as "firmtable_0" on ("firmtable_0".ID = "root".FIRMID)) as "personfirmview_0" on ("salespersontable_0".PERSON_ID = "personfirmview_0".PERSON_ID)) as "salespersontable_0" on ("root".accountID = "salespersontable_0".ACCOUNT_ID) group by "last name", "legal name"',
                    'Order is mapped through a view, which is not supported'),
        ported("testSimple", lambda f: f.find_all([f.product().name(), f.quantity().sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testSimpleOneAggInAnArray", lambda f: f.find_all([f.product().name(), f.quantity().sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testSimpleTwoAggs", lambda f: f.find_all([f.product().name(), f.quantity().sum(), f.quantity().sum() * 2]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testMax", lambda f: f.find_all([f.product().name(), f.quantity().max()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testMin", lambda f: f.find_all([f.product().name(), f.quantity().min()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testUsingAMultiplyInTheAggregation", lambda f: f.find_all([f.product().name(), f.quantity().sum() * 2]).group_by(f.product().name()).order_by(f.product().name().descending())),
        unsupported("testUsingFunctionInMapLambdaTakingAFirstParameterThatMustBeProcessed", f"{_SRC}::testUsingFunctionInMapLambdaTakingAFirstParameterThatMustBeProcessed",
                    'select "producttable_0".NAME as "prodName", sum("root".quantity * 2) * 2 as "cnt" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) group by "prodName" order by "prodName" desc',
                    'the aggregate argument is a user defined function'),
        ported("testSimpleWithFilter", lambda f: f.find_all([f.product().name(), f.quantity(), f.quantity().sum()], f.account().name().eq("Account 2")).group_by(f.product().name(), f.quantity()).order_by(f.product().name().ascending(), f.quantity().ascending())),
        not_supported("testFilterWithQualifiedProperty", f"{_SRC}::testFilterWithQualifiedProperty",
                    'select "producttable_0".NAME as "prodName", sum(-"root".quantity) as "qt" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) left outer join accountTable as "accounttable_0" on ("root".accountID = "accounttable_0".ID) where "accounttable_0".name = \'Account 1\' group by "prodName" order by "prodName" desc',
                    QUALIFIED_PROPERTIES),
        ported("testGroupByWithUnion", lambda f: f.find_all([f.quantity().alias("Quantity")]).concatenate(f.find_all([f.quantity().alias("Quantity")]), all=True).aggregate(sum=lambda r: r.Quantity.sum(), count=lambda r: count_all()).filter(lambda r: r.count > 0).select("sum")),
        not_supported("testGroupByAndFilterIsolatedJoinMerge", f"{_SRC}::testGroupByAndFilterIsolatedJoinMerge",
                    'select "synonymtable_0".NAME as "Cusip", sum("root".quantity) as "Total Quantity" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) left outer join (select "synonymtable_0".PRODID as PRODID, "synonymtable_0".NAME as NAME from productSchema.synonymTable as "synonymtable_0" where "synonymtable_0".TYPE = \'CUSIP\') as "synonymtable_0" on ("synonymtable_0".PRODID = "producttable_0".ID) left outer join productSchema.synonymTable as "synonymtable_1" on ("synonymtable_1".PRODID = "producttable_0".ID and "synonymtable_1".TYPE = \'CUSIP\') where "synonymtable_1".NAME = \'CUSIP1\' group by "Cusip"',
                    QUALIFIED_PROPERTIES),
        unsupported("testUniqueValueOnly3", f"{_SRC}::testUniqueValueOnly3",
                    'select "producttable_0".NAME as "prodName", count(distinct("root".quantity)) as "count", case when count(distinct("root".quantity)) = 1 then max("root".quantity) else null end as "uniqueValue" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) where "producttable_0".NAME = \'Firm C\' group by "prodName"',
                    'no uniqueValueOnly aggregation'),
        unsupported("testUniqueValueOnly4", f"{_SRC}::testUniqueValueOnly4",
                    'select "producttable_0".NAME as "prodName", count(distinct("root".quantity)) as "count", case when count(distinct("root".quantity)) = 1 then max("root".quantity) else -1 end as "uniqueValue" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) where "producttable_0".NAME = \'Firm C\' group by "prodName"',
                    'no uniqueValueOnly aggregation'),
        ported("testGroupByPercentile", lambda f: f.find_all([f.product().name(),
                                     f.quantity().percentile(0.9).alias("p1"),
                                     f.quantity().percentile(0.5, ascending=False, continuous=False).alias("p2"),
                                     f.quantity().percentile(0.75).alias("p3")])
                         .group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testStdDevSample", lambda f: f.find_all([f.product().name(), f.quantity().std()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testStdDevPopulation", lambda f: f.find_all([f.product().name(), f.quantity().std(ddof=0)]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testVarianceSample", lambda f: f.find_all([f.product().name(), f.quantity().var()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("testVariancePopulation", lambda f: f.find_all([f.product().name(), f.quantity().var(ddof=0)]).group_by(f.product().name()).order_by(f.product().name().descending())),
    ],
)


MODEL_GROUP_BY_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleJoinStrings", lambda f: f.find_all([f.first_name(), f.last_name().join("*")]).group_by(f.first_name())),
        unsupported("testGroupByWithWavgAggregation", f"{_SRC}::testGroupByWithWavgAggregation",
                    'select dateadd(day, 1, "root".tradeDate) as "tradeDate", count("root".ID) as "id count", (1.0 * sum("root".quantity * "root".weight)) / sum("root".weight) as "Weighted Average (Trade)" from weightedTradeTable as "root" group by "tradeDate" order by "tradeDate" asc',
                    'no weighted average aggregate'),
    ],
)


MODEL_GROUP_BY_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testJoinStringsWithAssociation", lambda f: f.find_all([f.legal_name(), f.employees().first_name().join("*")]).group_by(f.legal_name()).order_by(f.legal_name().ascending())),
        unsupported("testJoinStringsTwiceWithAssociation", f"{_SRC}::testJoinStringsTwiceWithAssociation",
                    'select "addresstable_0".TYPE as "type", listagg("firmtable_1".aggCol, \'-\') as "employeesFirstName" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, listagg("persontable_0".FIRSTNAME, \'*\') as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "type"',
                    'address type is an enumeration, which the model does not have'),
        ported("testUsingSameAggFunctionTwice", lambda f: f.find_all([f.legal_name(), f.employees().age().sum().sum()]).group_by(f.legal_name()).order_by(f.legal_name().ascending())),
        not_supported("testUsingSameAggFunctionTwiceUsingQualifier", f"{_SRC}::testUsingSameAggFunctionTwiceUsingQualifier",
                    'select "root".LEGALNAME as "legalName", sum("firmtable_1".aggCol) as "employeeAge" from firmTable as "root" left outer join (select "firmtable_2".ID as ID, sum("persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName" order by "legalName" asc',
                    QUALIFIED_PROPERTIES),
        unsupported("testAggToManyWithAverage", f"{_SRC}::testAggToManyWithAverage",
                    'select "addresstable_0".TYPE as "Address Type", count("root".LEGALNAME) as "Count of Firms", avg(1.0 * "persontable_0".AGE) as "Average Age of Employees", avg(1.0 * "firmtable_1".aggCol) as "Sum of Age of Employees Averaged", max("persontable_0".AGE) as "Max Age of Employees", max("firmtable_1".aggCol) as "Max of Sum of Age of Employees" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join personTable as "persontable_0" on ("root".ID = "persontable_0".FIRMID) left outer join (select "firmtable_2".ID as ID, sum("persontable_1".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_1" on ("firmtable_2".ID = "persontable_1".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "Address Type"',
                    'address type is an enumeration, which the model does not have'),
        unsupported("testUsingAnAssociationInTheMapFunctionNestedInAFunctionAndTwoGroupBysUsingOneAssociation", f"{_SRC}::testUsingAnAssociationInTheMapFunctionNestedInAFunctionAndTwoGroupBysUsingOneAssociation",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        unsupported("testUsingFunctionInMapLambdaTakingAParameter", f"{_SRC}::testUsingFunctionInMapLambdaTakingAParameter",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        unsupported("testUsingFunctionInMapLambdaTakingAPathParameter", f"{_SRC}::testUsingFunctionInMapLambdaTakingAPathParameter",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        unsupported("testUsingFunctionInMapLambdaTakingAFirstParameterThatMustBeProcessed2", f"{_SRC}::testUsingFunctionInMapLambdaTakingAFirstParameterThatMustBeProcessed2",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol * 2) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        unsupported("testUsingFunctionInMapLambdaTakingAPathParameterPartial", f"{_SRC}::testUsingFunctionInMapLambdaTakingAPathParameterPartial",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        unsupported("testUsingFunctionInMapLambdaTakingAParameterPartial", f"{_SRC}::testUsingFunctionInMapLambdaTakingAParameterPartial",
                    'select "root".LEGALNAME as "legalName", "addresstable_0".NAME as "addressName", sum("firmtable_1".aggCol) * 2 as "employeeAge" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) group by "legalName", "addressName" order by "legalName" asc',
                    'the aggregate argument is a user defined function'),
        ported("testGroupByIsDistinct", lambda f: f.find_all([f.legal_name(), f.employees().first_name().count_distinct(), f.employees().first_name().count(), (f.employees().first_name().count_distinct() == f.employees().first_name().count()).alias("IsDistinctFirstName"), f.employees().last_name().count_distinct(), f.employees().last_name().count(), (f.employees().last_name().count_distinct() == f.employees().last_name().count()).alias("IsDistinctLastName")]).group_by(f.legal_name()).order_by(f.legal_name().descending())),
        ported("testGroupByEmptyColsTerminalOperation", lambda f: f.find_all([f.legal_name().count()])),
        ported("testGroupByEmptyColsNonTerminalOperation", lambda f: f.find_all([f.legal_name().count().alias("Firm Count")]).filter(lambda r: getattr(r, "Firm Count") > 10)),
        unsupported("testAggToManyWithMaxInteger", f"{_SRC}::testAggToManyWithMaxInteger",
                    'select "addresstable_0".TYPE as "Address Type", max("persontable_0".AGE) as "Max Age of Employees" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join personTable as "persontable_0" on ("root".ID = "persontable_0".FIRMID) group by "Address Type"',
                    'address type is an enumeration, which the model does not have'),
        unsupported("testAggToManyWithMinInteger", f"{_SRC}::testAggToManyWithMinInteger",
                    'select "addresstable_0".TYPE as "Address Type", min("persontable_0".AGE) as "Min Age of Employees" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join personTable as "persontable_0" on ("root".ID = "persontable_0".FIRMID) group by "Address Type"',
                    'address type is an enumeration, which the model does not have'),
        unsupported("testAggToManyWithFilter", f"{_SRC}::testAggToManyWithFilter",
                    'select "addresstable_0".TYPE as "Address Type", avg(1.0 * "persontable_0".AGE) as "Average Age of Employees" from firmTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID) left outer join personTable as "persontable_0" on ("root".ID = "persontable_0".FIRMID) where "root".LEGALNAME = \'Firm X\' group by "Address Type"',
                    'address type is an enumeration, which the model does not have'),
        ported("testGroupByWithJoinH2", lambda f: f.find_all([f.legal_name(), f.employees().first_name(), constant(1).sum()]).group_by(f.legal_name(), f.employees().first_name()).order_by(f.legal_name().ascending(), f.employees().first_name().ascending())),
    ],
)


ACCOUNT_SPECS = FinderSpec(
    finder_name="AccountFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testAggToManyWithMaxDate", lambda f: f.find_all([f.name(), f.trades().date().max()]).group_by(f.name())),
        ported("testAggToManyWithMinDate", lambda f: f.find_all([f.name(), f.trades().date().min()]).group_by(f.name())),
    ],
)
