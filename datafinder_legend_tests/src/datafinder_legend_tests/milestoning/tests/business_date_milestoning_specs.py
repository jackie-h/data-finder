"""
Ported from legend-engine core_relational ``milestoning/tests/testBusinessDateMilestoning.pure``.

``BUSINESS_DATE_PRODUCT_SPECS`` runs on the business date range mapping (milestoning/tests/business_date_mapping.md):
Product, ProductClassification and Exchange have a ``from_z``/``thru_z`` range and Order has no milestoning. A date given to
a navigation, such as Legend's ``$p.classification(%2015-10-16)``, is ``f.classification(business_date=...)``; the
milestoned qualified properties that pass ``$this.businessDate`` along are the same query with the date written out.
The rest are recorded as unsupported: the finder cannot express them yet, or the port does not load their mapping.
"""
from datafinder import now
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported, USER_DEFINED_FUNCTIONS
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL, EXISTS_THROUGH_A_FILTERED_STEP
from datafinder_legend_tests.legend import ROWS, STRING_AGG_ORDER

_SRC = "milestoning/tests/testBusinessDateMilestoning.pure"
_MAPPING = "milestoning/tests/business_date_mapping.md"


BUSINESS_DATE_MILESTONING_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testBusinessDateInjectionFromVarReferenceWithProject", f"{_SRC}::testBusinessDateInjectionFromVarReferenceWithProject",
                    'select "ordertable_1".type as "productType" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= "root".orderDate and "producttable_0".thru_z > "root".orderDate) left outer join (select "ordertable_2".id as id, "orderdetailstable_0".settlementDate as settlementDate, "producttable_1".type as type from OrderTable as "ordertable_2" left outer join ProductTable as "producttable_1" on ("ordertable_2".prodFk = "producttable_1".id) left outer join OrderDetailsTable as "orderdetailstable_0" on ("ordertable_2".id = "orderdetailstable_0".id) where "producttable_1".from_z <= "orderdetailstable_0".settlementDate and "producttable_1".thru_z > "orderdetailstable_0".settlementDate) as "ordertable_1" on ("root".id = "ordertable_1".id) where "producttable_0".type = \'STOCK\'',
                    'a milestoning date taken from a column of the row (o.product(o.orderDate)): a navigation takes a date, not a column'),
        unsupported("testBusinessDateInjectionFromParentVarReferenceWithProject", f"{_SRC}::testBusinessDateInjectionFromParentVarReferenceWithProject",
                    'select "productclassificationtable_0".type as "productType" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= "root".orderDate and "producttable_0".thru_z > "root".orderDate) left outer join (select "productclassificationtable_1".type as type, "productclassificationtable_1".from_z as from_z, "productclassificationtable_1".thru_z as thru_z from ProductClassificationTable as "productclassificationtable_1" where "productclassificationtable_1".type = \'STOCK\') as "productclassificationtable_0" on ("productclassificationtable_0".from_z <= "root".orderDate and "productclassificationtable_0".thru_z > "root".orderDate and "producttable_0".type = "productclassificationtable_0".type and "productclassificationtable_0".type = \'STOCK\') where "producttable_0".type = \'STOCK\'',
                    'a milestoning date taken from a column of the row (o.product(o.orderDate)): a navigation takes a date, not a column'),
        not_supported("testBusinessDateInjectionFromVarReferenceInProjectUsingExternalFunction", f"{_SRC}::testBusinessDateInjectionFromVarReferenceInProjectUsingExternalFunction",
                    'select "root".id as "orderId" from OrderTable as "root" left outer join (select "ordertable_2".id as id from OrderTable as "ordertable_2" left outer join ProductTable as "producttable_0" on ("ordertable_2".prodFk = "producttable_0".id and "producttable_0".from_z <= "ordertable_2".orderDate and "producttable_0".thru_z > "ordertable_2".orderDate) where "producttable_0".type = \'STOCK\') as "ordertable_1" on ("root".id = "ordertable_1".id)',
                    USER_DEFINED_FUNCTIONS),
        unsupported("testMilestoningCriteriaAppliedToSimplePropertyJoinFromTemporalClass", f"{_SRC}::testMilestoningCriteriaAppliedToSimplePropertyJoinFromTemporalClass",
                    'select "root".id as "id", "productdescriptiontable_0".description as "stockProductName" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-10-16\' and "producttable_0".thru_z > DATE\'2015-10-16\') left outer join (select "stockproducttable_1".id as id from StockProductTable as "stockproducttable_1" where "stockproducttable_1".from_z <= DATE\'2015-10-16\' and "stockproducttable_1".thru_z > DATE\'2015-10-16\') as "stockproducttable_0" on ("producttable_0".id = "stockproducttable_0".id) left outer join ProductDescriptionTable as "productdescriptiontable_0" on ("stockproducttable_0".id = "productdescriptiontable_0".id)',
                    'a milestoning date taken from a column of the row (o.product(o.orderDate)): a navigation takes a date, not a column; and a property mapped to a column of a joined table, through a chain of joins (stockProductName, a name read through bridge tables): a mapping property is a column of its own table'),
        not_supported("testMilestoningCriteriaAppliedToSimplePropertyJoinFromTemporalClassThroughQualifiedProperty", f"{_SRC}::testMilestoningCriteriaAppliedToSimplePropertyJoinFromTemporalClassThroughQualifiedProperty",
                    'select "root".id as "id", "productdescriptiontable_0".description as "stockProductName" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-10-16\' and "producttable_0".thru_z > DATE\'2015-10-16\') left outer join (select "stockproducttable_1".id as id from StockProductTable as "stockproducttable_1" where "stockproducttable_1".from_z <= DATE\'2015-10-16\' and "stockproducttable_1".thru_z > DATE\'2015-10-16\') as "stockproducttable_0" on ("producttable_0".id = "stockproducttable_0".id) left outer join ProductDescriptionTable as "productdescriptiontable_0" on ("stockproducttable_0".id = "productdescriptiontable_0".id)',
                    QUALIFIED_PROPERTIES),
        unsupported("testMilestonedQualifiedPropertyUsedOnSuperTypeInEmbedded", f"{_SRC}::testMilestonedQualifiedPropertyUsedOnSuperTypeInEmbedded",
                    'select "root".type as "classificationType" from ProductTable as "root" where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'an embedded mapping of a class with a subtype (StockProduct, the filter of its mapping) and isolation of its joins'),
        unsupported("testMilestoneFiltersAreNotAppliedToEmbeddedPropertiesInQualifiersTriggeringIsolationSelfJoin", f"{_SRC}::testMilestoneFiltersAreNotAppliedToEmbeddedPropertiesInQualifiersTriggeringIsolationSelfJoin",
                    'select "productexchangetable_0".name as "1" from ProductTable as "root" left outer join ProductExchangeTable as "productexchangetable_0" on ("root".exchange = "productexchangetable_0".name and "productexchangetable_0".from_z <= DATE\'2015-10-16\' and "productexchangetable_0".thru_z > DATE\'2015-10-16\') where "root".type = \'STOCK\' and "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'an embedded mapping of a class with a subtype (StockProduct, the filter of its mapping) and isolation of its joins'),
        unsupported("testIsolationOfIntermediateJoinsInMultiLevelPropertyJoin", f"{_SRC}::testIsolationOfIntermediateJoinsInMultiLevelPropertyJoin",
                    'select "systemtable_0".name as "name" from ProductTable as "root" left outer join ProductClassificationSystemTable as "productclassificationsystemtable_0" on ("root".classificationSystemId = "productclassificationsystemtable_0".id and "productclassificationsystemtable_0".from_z <= DATE\'2015-10-17\' and "productclassificationsystemtable_0".thru_z > DATE\'2015-10-17\') left outer join SystemTable as "systemtable_0" on ("productclassificationsystemtable_0".name = "systemtable_0".name) where "root".type = \'STOCK\' and "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'an embedded mapping of a class with a subtype (StockProduct, the filter of its mapping) and isolation of its joins'),
        unsupported("testMilestoningCriteriaAppliedToJoinFromViewRoot", f"{_SRC}::testMilestoningCriteriaAppliedToJoinFromViewRoot",
                    'select "root".pnl as "pnl", "root".supportContact as "supportContact" from (select distinct "root".TRADE_ID as TRADE_ID, "root".pnl as pnl, "salespersontable_0".NAME as supportContact, \'2016-07-22\' as "k_businessDate" from tradePnlTable as "root" left outer join tradeTable as "tradetable_0" on ("root".TRADE_ID = "tradetable_0".ID) left outer join salesPersonTable as "salespersontable_0" on ("tradetable_0".accountID = "salespersontable_0".ACCOUNT_ID and "salespersontable_0".from_z <= DATE\'2016-07-22\' and "salespersontable_0".thru_z > DATE\'2016-07-22\') where "root".from_z <= DATE\'2016-07-22\' and "root".thru_z > DATE\'2016-07-22\') as "root"',
                    'a milestoned class mapped through a view whose own joins to a milestoned table take the business date (TradePnl, the view of tradePnlTable and salesPersonTable): a Query is fixed SQL, so the date is applied outside it and cannot reach the joins inside it'),
        unsupported("testMilestonedChainedJoinsWithAlias", f"{_SRC}::testMilestonedChainedJoinsWithAlias",
                    'select "root".id as "Car Id", "person_0".id_1 as "Bicycle/Id", "root".description as "Car Description", "person_0".description as "Bicycle/Description" from Cars as "root" left outer join (select "person_1".id as id, "bicycles_0".id as id_1, "bicycles_0".description as description from Person as "person_1" inner join Bicycles as "bicycles_0" on ("person_1".id = "bicycles_0".id) where "bicycles_0".in_z <= DATE\'2025-01-01\' and "bicycles_0".out_z > DATE\'2025-01-01\') as "person_0" on ("person_0".id = "root".id) where "root".in_z <= DATE\'2025-01-01\' and "root".out_z > DATE\'2025-01-01\'',
                    'an association between subtypes of a class (Car and Bicycle, the subtypes of Vehicle) that joins through the person table with an inner join (milestoningmapWithVehicles): the subtype and the inner join in the mapping are not features, and it is not a view'),
        unsupported("testMilestoningCriteriaOriginatingFromQualifiedPropertyAppliedToSimplePropertyMultiOperationalJoinFromTemporalClass", f"{_SRC}::testMilestoningCriteriaOriginatingFromQualifiedPropertyAppliedToSimplePropertyMultiOperationalJoinFromTemporalClass",
                    'select "root".id as "id", "productexchangetable_0".name as "productExchangeNameUsingDateConstantPropagatedFromQP" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-10-16\' and "producttable_0".thru_z > DATE\'2015-10-16\') left outer join (select "productclassificationtable_1".type as type, "productclassificationtable_1".exchange from ProductClassificationTable as "productclassificationtable_1" where "productclassificationtable_1".from_z <= DATE\'9999-12-31\' and "productclassificationtable_1".thru_z > DATE\'9999-12-31\') as "productclassificationtable_0" on ("producttable_0".type = "productclassificationtable_0".type) left outer join (select "productexchangetable_1".name as name from ProductExchangeTable as "productexchangetable_1" where "productexchangetable_1".from_z <= DATE\'9999-12-31\' and "productexchangetable_1".thru_z > DATE\'9999-12-31\') as "productexchangetable_0" on ("productclassificationtable_0".exchange = "productexchangetable_0".name or ("productclassificationtable_0".exchange is null and "productexchangetable_0".name is null))',
                    'a join defined with several operations (milestoningmapMultipleJoinOperations), whose mapping is not loaded'),
        unsupported("testMilestoningContextPropagationForSimplePropertyReferenceWithMultipleJoinsViaProject", f"{_SRC}::testMilestoningContextPropagationForSimplePropertyReferenceWithMultipleJoinsViaProject",
                    'select "producttable_0".name as "productName" from OrderTable as "root" left outer join (select "producttable_1".id as id, "producttable_1".from_z as from_z, "producttable_1".thru_z as thru_z, "producttable3_2".name as name from ProductTable as "producttable_1" left outer join (select "producttable2_1".identifier as identifier from ProductTable2 as "producttable2_1" where "producttable2_1".from_z <= DATE\'2015-09-01\' and "producttable2_1".thru_z > DATE\'2015-09-01\') as "producttable2_0" on ("producttable_1".id = "producttable2_0".identifier) left outer join (select "producttable3_1".name as name, "producttable3_1".id as id from ProductTable3 as "producttable3_1" where "producttable3_1".from_z <= DATE\'2015-09-01\' and "producttable3_1".thru_z > DATE\'2015-09-01\') as "producttable3_0" on ("producttable2_0".identifier = "producttable3_0".id) left outer join ProductTable2 as "producttable2_2" on ("producttable_1".id = "producttable2_2".identifier and "producttable2_2".from_z <= DATE\'2015-09-01\' and "producttable2_2".thru_z > DATE\'2015-09-01\') left outer join (select "producttable3_2".name as name, "producttable3_2".id as id from ProductTable3 as "producttable3_2" where "producttable3_2".from_z <= DATE\'2015-09-01\' and "producttable3_2".thru_z > DATE\'2015-09-01\') as "producttable3_2" on ("producttable2_2".identifier = "producttable3_2".id) where "producttable3_0".name = \'ProductName1\' and "producttable_1".from_z <= DATE\'2015-09-01\' and "producttable_1".thru_z > DATE\'2015-09-01\') as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-09-01\' and "producttable_0".thru_z > DATE\'2015-09-01\')',
                    'a property mapped to a column of a joined table, through a chain of joins (stockProductName, a name read through bridge tables): a mapping property is a column of its own table'),
        unsupported("testFilterOnMilestonedClassInProjectWithTDSFilter", f"{_SRC}::testFilterOnMilestonedClassInProjectWithTDSFilter",
                    'select "producttable_0".name as "productName" from OrderTable as "root" left outer join (select "producttable_1".id as id, "producttable_1".from_z as from_z, "producttable_1".thru_z as thru_z, "producttable3_2".name as name from ProductTable as "producttable_1" left outer join (select "producttable2_1".identifier as identifier from ProductTable2 as "producttable2_1" where "producttable2_1".from_z <= DATE\'2015-09-01\' and "producttable2_1".thru_z > DATE\'2015-09-01\') as "producttable2_0" on ("producttable_1".id = "producttable2_0".identifier) left outer join (select "producttable3_1".name as name, "producttable3_1".id as id from ProductTable3 as "producttable3_1" where "producttable3_1".from_z <= DATE\'2015-09-01\' and "producttable3_1".thru_z > DATE\'2015-09-01\') as "producttable3_0" on ("producttable2_0".identifier = "producttable3_0".id) left outer join ProductTable2 as "producttable2_2" on ("producttable_1".id = "producttable2_2".identifier and "producttable2_2".from_z <= DATE\'2015-09-01\' and "producttable2_2".thru_z > DATE\'2015-09-01\') left outer join (select "producttable3_2".name as name, "producttable3_2".id as id from ProductTable3 as "producttable3_2" where "producttable3_2".from_z <= DATE\'2015-09-01\' and "producttable3_2".thru_z > DATE\'2015-09-01\') as "producttable3_2" on ("producttable2_2".identifier = "producttable3_2".id) where "producttable3_0".name = \'ProductName1\' and "producttable_1".from_z <= DATE\'2015-09-01\' and "producttable_1".thru_z > DATE\'2015-09-01\') as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-09-01\' and "producttable_0".thru_z > DATE\'2015-09-01\') where "producttable_0".name = \'ProductName1\'',
                    'a property mapped to a column of a joined table, through a chain of two milestoned joins (Product.name is ProductTable3.name, reached through ProductTable2: TestMapping): a mapping property is a column of its own table, and the business date must reach the milestoned tables of the chain, which a Query cannot take'),
        unsupported("testMultiLevelIsolatedToSubSelectHasCorrectExtraColumns", f"{_SRC}::testMultiLevelIsolatedToSubSelectHasCorrectExtraColumns",
                    'select "root".id as "id", case when "productexchangetable_0".city = \'London\' then \'true\' else \'false\' end as "isBrexitClassificationTypeExchange" from ProductTable as "root" left outer join ProductClassificationTable as "productclassificationtable_0" on ("root".type = "productclassificationtable_0".type and "productclassificationtable_0".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') left outer join (select "productexchangetable_1".city as city, "productexchangetable_1".name as name from ProductExchangeTable as "productexchangetable_1" where "productexchangetable_1".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') as "productexchangetable_0" on ("productclassificationtable_0".exchange = "productexchangetable_0".name) where "root".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\'',
                    '%latest, and a property that is an expression of the enumeration of a joined classification'),
        not_supported("testCalculationOnBusinessDateInGetAll", f"{_SRC}::testCalculationOnBusinessDateInGetAll",
                    'select "unionalias_0"."businessDate" as "businessDate", "unionalias_0"."name" as "name" from (select "root".name as "name", cast(truncate(DATE\'2015-10-16\') as date) as "businessDate" from ProductTable as "root" where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\' union all select "root".name as "name", cast(truncate(dateadd(day, -1, DATE\'2015-10-16\')) as date) as "businessDate" from ProductTable as "root" where "root".from_z <= dateadd(day, -1, DATE\'2015-10-16\') and "root".thru_z > dateadd(day, -1, DATE\'2015-10-16\')) as "unionalias_0" order by "businessDate" asc, "name" asc',
                    USER_DEFINED_FUNCTIONS),
        unsupported('testBusinessTemporalPredicateOnLeftOuterFilterJoinTopLevel', f"{_SRC}::testBusinessTemporalPredicateOnLeftOuterFilterJoinTopLevel",
                    'select "root".name as "name" from ProductTable as "root" left outer join ProductExchangeTable as "productexchangetable_0" on ("root".exchange = "productexchangetable_0".name and "productexchangetable_0".from_z <= DATE\'2015-09-01\' and "productexchangetable_0".thru_z > DATE\'2015-09-01\') where "productexchangetable_0".city = \'London\' and "root".from_z <= DATE\'2015-09-01\' and "root".thru_z > DATE\'2015-09-01\'',
                    'a class mapping filter (~filter) over a join to a milestoned table, whose mapping (milestoningmapWithFilterViaJoin) is not loaded'),
        unsupported('testBusinessTemporalPredicateOnLeftOuterFilterJoinNavigation', f"{_SRC}::testBusinessTemporalPredicateOnLeftOuterFilterJoinNavigation",
                    'select "producttable_0".name as "name" from OrderTable as "root" left outer join (select "producttable_1".id as id, "producttable_1".name as name from ProductTable as "producttable_1" left outer join ProductExchangeTable as "productexchangetable_0" on ("producttable_1".exchange = "productexchangetable_0".name and "productexchangetable_0".from_z <= DATE\'2015-09-01\' and "productexchangetable_0".thru_z > DATE\'2015-09-01\') where "producttable_1".from_z <= DATE\'2015-09-01\' and "producttable_1".thru_z > DATE\'2015-09-01\' and "productexchangetable_0".city = \'London\') as "producttable_0" on ("root".prodFk = "producttable_0".id)',
                    'a class mapping filter (~filter) over a join to a milestoned table, whose mapping (milestoningmapWithFilterViaJoin) is not loaded'),
        unsupported('testBusinessTemporalPredicateOnInnerFilterJoinNavigation', f"{_SRC}::testBusinessTemporalPredicateOnInnerFilterJoinNavigation",
                    'select "producttable_0".name as "name" from OrderTable as "root" left outer join (select "root".id as id, "root".name as name, "root".type as type, "root".exchange as exchange, "root".classificationSystemId as classificationSystemId, "root".referenceSystemName as referenceSystemName, "root".externalReferenceSystemName as externalReferenceSystemName, "root".from_z as from_z, "root".thru_z as thru_z from ProductTable as "root" inner join ProductExchangeTable as "productexchangetable_0" on ("root".exchange = "productexchangetable_0".name and "productexchangetable_0".from_z <= DATE\'2015-09-01\' and "productexchangetable_0".thru_z > DATE\'2015-09-01\') where "productexchangetable_0".city = \'London\' and "root".from_z <= DATE\'2015-09-01\' and "root".thru_z > DATE\'2015-09-01\') as "producttable_0" on ("root".prodFk = "producttable_0".id)',
                    'a class mapping filter (~filter) whose join is an inner join, to a milestoned table, whose mapping (milestoningmapWithInnerFilterViaJoin) is not loaded'),
        unsupported('testBusinessTemporalPredicateOnMultiHopFilterJoinNavigation', f"{_SRC}::testBusinessTemporalPredicateOnMultiHopFilterJoinNavigation",
                    'select "producttable_0".name as "name" from OrderTable as "root" left outer join (select "producttable_1".id as id, "producttable_1".name as name from ProductTable as "producttable_1" left outer join (select "productexchangetable_0".name as name from ProductExchangeTable as "productexchangetable_0" where "productexchangetable_0".from_z <= DATE\'2015-09-01\' and "productexchangetable_0".thru_z > DATE\'2015-09-01\') as "productexchangetable_0" on ("producttable_1".exchange = "productexchangetable_0".name) left outer join ProductClassificationTable as "productclassificationtable_0" on ("productclassificationtable_0".exchange = "productexchangetable_0".name and "productclassificationtable_0".from_z <= DATE\'2015-09-01\' and "productclassificationtable_0".thru_z > DATE\'2015-09-01\') where "producttable_1".from_z <= DATE\'2015-09-01\' and "producttable_1".thru_z > DATE\'2015-09-01\' and "productclassificationtable_0".type = \'STOCK\') as "producttable_0" on ("root".prodFk = "producttable_0".id)',
                    'a class mapping filter (~filter) through several joins to a milestoned table, whose mapping (milestoningmapWithMultiHopFilterViaJoin) is not loaded'),
        unsupported('testBusinessDateInjectionFromVarReferenceWithUnion', f"{_SRC}::testBusinessDateInjectionFromVarReferenceWithUnion",
                    'select "cars_0".id as "Car Details/Car/Id", "bicycles_0".id as "Car Details/Car/Bicycle/Id", "bicycles_0".description as "Car Details/Car/Bicycle/Description" from (select "root".id as "pk_0_0", null as "pk_0_1", "root".id as id_0, null as id_1, "root".time as "CarDetailstime_CarDetailstime" from CarDetails as "root" union all select null as "pk_0_0", "root".id as "pk_0_1", null as id_0, "root".id as id_1, "root".time as "CarDetailstime_CarDetailstime" from CarDetails as "root") as "unionBase" left outer join Cars as "cars_0" on (("cars_0".id = "unionBase".id_0 or "cars_0".id = "unionBase".id_1) and "cars_0".in_z <= "unionBase"."CarDetailstime_CarDetailstime" and "cars_0".out_z > "unionBase"."CarDetailstime_CarDetailstime") left outer join (select "bicycles_1".id as id, "bicycles_1".in_z as in_z, "bicycles_1".out_z as out_z, "bicycles_1".description as description from Bicycles as "bicycles_1") as "bicycles_0" on ("bicycles_0".in_z <= "unionBase"."CarDetailstime_CarDetailstime" and "bicycles_0".out_z > "unionBase"."CarDetailstime_CarDetailstime" and "cars_0".id = "bicycles_0".id)',
                    'union class mappings (Operation_SetImplementation) of milestoned classes (milestoningmapWithVehiclesUnion)'),
        unsupported('testDerivedDateArgFromNestedQualifiedProperty', f"{_SRC}::testDerivedDateArgFromNestedQualifiedProperty",
                    'select "root".id as "orderId", "productclassificationtable_0".type as "classificationType" from OrderTable as "root" left outer join (select "ordertable_2".id as id, "orderdetailstable_0".settlementDate as settlementDate, "producttable_0".type as type from OrderTable as "ordertable_2" left outer join OrderDetailsTable as "orderdetailstable_0" on ("ordertable_2".id = "orderdetailstable_0".id) left outer join ProductTable as "producttable_0" on ("ordertable_2".prodFk = "producttable_0".id) where "producttable_0".from_z <= dateadd(day, -1, "orderdetailstable_0".settlementDate) and "producttable_0".thru_z > dateadd(day, -1, "orderdetailstable_0".settlementDate)) as "ordertable_1" on ("root".id = "ordertable_1".id) left outer join (select "productclassificationtable_1".type as type, "productclassificationtable_1".from_z as from_z, "productclassificationtable_1".thru_z as thru_z from ProductClassificationTable as "productclassificationtable_1") as "productclassificationtable_0" on ("productclassificationtable_0".from_z <= dateadd(day, -1, "ordertable_1".settlementDate) and "productclassificationtable_0".thru_z > dateadd(day, -1, "ordertable_1".settlementDate) and "ordertable_1".type = "productclassificationtable_0".type)',
                    'a milestoning date taken from a column of the row (o.orderDetails.settlementDate): a navigation takes a date, not a column'),
    ],
)


BUSINESS_DATE_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testPopulationOfMilestonedThisBusinessDatesInProject", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().type_()])),
        ported("testMilestonedThisBusinessDateInPosition1InQualfiedPropertySequence", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().exchange(business_date="2019-01-01").name()])),
        ported("testMilestonedThisBusinessDateInPosition2InQualfiedPropertySequence", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification(business_date="2019-01-01").exchange(business_date="2015-10-16").name()])),
        ported("testMilestonedThisBusinessDateWithNonThisAccessParameter", lambda f: f.find_all("2015-10-16", None, [f.classification().type_()])),
        ported("testMilestonedQualifiedPropertyWithDateProvidedByFunction", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification(business_date="2015-01-01").type_()])),
        ported("testMilestonedThisBusinessDateWithNestedDerivedProperty", lambda f: f.find_all("2015-10-16", None, [f.classification().exchange().name()])),
        ported("testMilestoningQueryWithSimpleProjectWithMilestoneFilter", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().description()], f.classification().type_().eq("STOCK").and_(f.exchange(business_date="2015-10-17").name().eq("LNSE")))),
        ported("testProjectWithMilestoning", lambda f: f.find_all("2015-10-16", None, [(f.classification(business_date="2015-10-16").type_() == "STOCK").alias("c1")])),
        ported("testMilestonedThisBusinessDateInPosition1InQualfiedPropertySequence2", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification(business_date="2015-10-16").exchange(business_date="2019-01-01").name().alias("classificationType")])),
        ported("testMilestonedThisBusinessDateUsedAsParameterToFunctionParametersOfMilestonedQualifiedProperty", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification(business_date="2015-10-17").exchange(business_date="2015-10-17").name().alias("classificationType")])),
        ported("testMilestoningFilterPropagationWithNowInFilter", lambda f: f.find_all("2015-08-15", None, [f.name()], f.orders().order_date() < now())),
    ],
)


BUSINESS_DATE_GROUP_BY_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testMilestoningQueryWithGroupByFilterWithMilestoning", lambda f: f.find_all("2015-10-16", None, [f.name(), f.synonyms(business_date="2015-10-16").synonym().join("*")], f.classification().type_().eq("STOCK").and_(f.exchange(business_date="2015-10-17").name().eq("LNSE"))).group_by(f.name())),
    ],
)


BUSINESS_DATE_AGG_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testMilestoningQueryWithAggProjectWithMilestoneFilter", lambda f: f.find_all("2015-10-16", None, [f.name(), f.synonyms(business_date="2015-10-16").synonym().join("*")], f.classification().type_().eq("STOCK").and_(f.exchange(business_date="2015-10-17").name().eq("LNSE")))),
    ],
)


BUSINESS_DATE_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testNonMilestoningQueryWithMilestoneFilterProject", lambda f: f.find_all([f.id_(), f.product(business_date="2015-10-15").name()], f.product(business_date="2015-10-15", id=2).exists())),
        ported("testNonMilestoningQueryWithMilestoneFilterProjectUsingSamePropertyWithDifferentDates", lambda f: f.find_all([f.id_(), f.product(business_date="2015-10-16").name()], f.product(business_date="2015-10-15", id=2).exists())),
        ported("testBusinessDatePropagationInColFunction", lambda f: f.find_all([f.description().description().alias("orderDesc"), f.product(business_date="2016-01-01").name().alias("prodName")])),
        ported("testBusinessDatePropagationInColFunctionWithDoc", lambda f: f.find_all([f.description().description().alias("orderDesc"), f.product(business_date="2016-01-01").name().alias("prodName")])),
        ported("testMilestoningCriteriaOriginatingFromQualifiedPropertyAppliedToSimplePropertyJoinFromTemporalClass", lambda f: f.find_all([f.id_(), f.product(business_date="2015-10-16").classification(business_date="9999-12-31").exchange(business_date="9999-12-31").name().alias("productExchangeNameUsingDateConstantPropagatedFromQP")])),
        ported("testMilestoningCriteriaAppliedToJoinsOnBusinessTemporalClassForComplexProperty", lambda f: f.find_all([f.id_().alias("orderId"), f.stock_product(business_date="2015-10-16").name().alias("stockProductName")])),
        ported("testDerivedDateArgFromOuterVarInProjectLambda", lambda f: f.find_all([f.id_(), f.product(business_date="2015-10-15").name()])),
    ],
)


BUSINESS_DATE_EXISTS_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoningFilterPropagationThroughFilter", lambda f: f.find_all("2015-08-15", None, [f.name()], f.orders(id=1).exists())),
        ported("testMilestoningFilterPropagationThroughProject", lambda f: f.find_all("2015-08-15", None, [f.name(), f.orders(id=1).exists()])),
        ported("testMilestoningFilterPropagationThroughNestedFilter", lambda f: f.find_all("2015-08-15", None, [f.name()], f.orders().filter(lambda o: o.id_().eq(1)).description().exists())),
    ],
)


BUSINESS_DATE_EMBEDDED_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/embedded_system_mapping.md",
    expectations=[
        ported("testIsolationWhereLeftSideOfFilterIsEmbedded", lambda f: f.find_all("2015-10-16", None, [f.name()], f.classification().system().name().eq("SYS1"))),
    ],
)
