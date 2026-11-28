"""
Ported from legend-engine core_relational ``milestoning/tests/testBiTemporalDateMilestoning.pure``.

Legend's ``X.all(processingDate, businessDate)`` is ``find_all(business_date, processing_datetime, ...)`` here, and
a date propagates to every milestoned table the query joins to. Legend's per-property dates
(``biTemporalProduct(%processing, %business)``) are the ``processing_time=`` and ``business_date=`` of the accessor; a date
not given on a property comes from the property before it, or from the query. Not ported: ``%latest`` and the variable
references, and the mappings the port does not load.
Mapping: milestoning/tests/milestoning_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL

_SRC = "milestoning/tests/testBiTemporalDateMilestoning.pure"

BITEMPORAL_PRODUCT_SPECS = FinderSpec(
    finder_name="BiTemporalProductFinder",
    mapping_file="milestoning/tests/milestoning_mapping.md",
    expectations=[
        ported("testBiTemporalToBiTemporalDatePropagationForAll", lambda f: f.find_all("2017-06-10", "2017-06-11", [f.bi_temporal_classification().type_()])),
        ported("testPopulationOfMilestonedThisBiTemporalDatesInProject", lambda f: f.find_all("2015-10-16", "9999-12-31",
                                    [f.id_(), f.bi_temporal_classification().type_()])),
        ported("testBiTemporalToBiTemporalSingleDatePropagationForAll", lambda f: f.find_all("2017-06-10", "2017-06-11",
                                    [f.bi_temporal_classification(business_date="2017-06-12").type_()])),
        ported("testBiTemporalToSingleSingleTemporalDatePropagation", lambda f: f.find_all("2017-6-10", "2017-6-11", [f.classification().type_()])),
    ],
)


BI_TEMPORAL_DATE_MILESTONING_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testMultipleBiTemporalPropertyUsageInProjectWithMilestoningInfinitySpecifiedInDB", f"{_SRC}::testMultipleBiTemporalPropertyUsageInProjectWithMilestoningInfinitySpecifiedInDB",
                    'select "bitemporalproductclassificationtablewithlatest_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTableWithLatest as "bitemporalproducttablewithlatest_0" on ("root".prodFk = "bitemporalproducttablewithlatest_0".id and "bitemporalproducttablewithlatest_0".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproducttablewithlatest_0".thru_z = DATE\'9999-12-31\') left outer join (select "bitemporalproductclassificationtablewithlatest_1".type as type from BiTemporalProductClassificationTableWithLatest as "bitemporalproductclassificationtablewithlatest_1" where "bitemporalproductclassificationtablewithlatest_1".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproductclassificationtablewithlatest_1".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') as "bitemporalproductclassificationtablewithlatest_0" on ("bitemporalproducttablewithlatest_0".type = "bitemporalproductclassificationtablewithlatest_0".type)',
                    '%latest: the finder has no latest version of a milestoned table'),
        unsupported("testMultipleBiTemporalPropertyUsageInProjectPathWithMilestoningInfinitySpecifiedInDBPlusLatestPropagation", f"{_SRC}::testMultipleBiTemporalPropertyUsageInProjectPathWithMilestoningInfinitySpecifiedInDBPlusLatestPropagation",
                    'select "bitemporalproductclassificationtablewithlatest_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTableWithLatest as "bitemporalproducttablewithlatest_0" on ("root".prodFk = "bitemporalproducttablewithlatest_0".id and "bitemporalproducttablewithlatest_0".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproducttablewithlatest_0".thru_z = DATE\'9999-12-31\') left outer join (select "bitemporalproductclassificationtablewithlatest_1".type as type from BiTemporalProductClassificationTableWithLatest as "bitemporalproductclassificationtablewithlatest_1" where "bitemporalproductclassificationtablewithlatest_1".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproductclassificationtablewithlatest_1".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') as "bitemporalproductclassificationtablewithlatest_0" on ("bitemporalproducttablewithlatest_0".type = "bitemporalproductclassificationtablewithlatest_0".type)',
                    '%latest: the finder has no latest version of a milestoned table'),
        unsupported("testMultipleBiTemporalPropertyUsageInProjectWithMilestoningInfinitySpecifiedInDBPlusLatestPropagation", f"{_SRC}::testMultipleBiTemporalPropertyUsageInProjectWithMilestoningInfinitySpecifiedInDBPlusLatestPropagation",
                    'select "bitemporalproductclassificationtablewithlatest_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTableWithLatest as "bitemporalproducttablewithlatest_0" on ("root".prodFk = "bitemporalproducttablewithlatest_0".id and "bitemporalproducttablewithlatest_0".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproducttablewithlatest_0".thru_z = DATE\'9999-12-31\') left outer join (select "bitemporalproductclassificationtablewithlatest_1".type as type from BiTemporalProductClassificationTableWithLatest as "bitemporalproductclassificationtablewithlatest_1" where "bitemporalproductclassificationtablewithlatest_1".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproductclassificationtablewithlatest_1".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') as "bitemporalproductclassificationtablewithlatest_0" on ("bitemporalproducttablewithlatest_0".type = "bitemporalproductclassificationtablewithlatest_0".type)',
                    '%latest: the finder has no latest version of a milestoned table'),
        not_supported("testPopulationOfMilestonedThisBiTemporalDatesInProjectAgainstNonMilestonedStore", f"{_SRC}::testPopulationOfMilestonedThisBiTemporalDatesInProjectAgainstNonMilestonedStore",
                    'select "root".id as "id", "productclassificationtablenomilestoning_0".type as "classificationType" from ProductTableNoMilestoning as "root" left outer join ProductClassificationTableNoMilestoning as "productclassificationtablenomilestoning_0" on ("root".type = "productclassificationtablenomilestoning_0".type)',
                    QUALIFIED_PROPERTIES),
        unsupported("testBiTemporalToBiTemporalProjectWithMilestoningInfinitySpecifiedInDB", f"{_SRC}::testBiTemporalToBiTemporalProjectWithMilestoningInfinitySpecifiedInDB",
                    'select "bitemporalproductclassificationtablewithlatest_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTableWithLatest as "bitemporalproducttablewithlatest_0" on ("root".prodFk = "bitemporalproducttablewithlatest_0".id and "bitemporalproducttablewithlatest_0".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproducttablewithlatest_0".thru_z = DATE\'9999-12-31\') left outer join (select "bitemporalproductclassificationtablewithlatest_1".type as type from BiTemporalProductClassificationTableWithLatest as "bitemporalproductclassificationtablewithlatest_1" where "bitemporalproductclassificationtablewithlatest_1".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproductclassificationtablewithlatest_1".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') as "bitemporalproductclassificationtablewithlatest_0" on ("bitemporalproducttablewithlatest_0".type = "bitemporalproductclassificationtablewithlatest_0".type)',
                    '%latest: the finder has no latest version of a milestoned table'),
        unsupported("testBiTemporalToBiTemporalProcessingDateProjectWithMilestoningInfinitySpecifiedInDB", f"{_SRC}::testBiTemporalToBiTemporalProcessingDateProjectWithMilestoningInfinitySpecifiedInDB",
                    'select "bitemporalproductclassificationtablewithlatest_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTableWithLatest as "bitemporalproducttablewithlatest_0" on ("root".prodFk = "bitemporalproducttablewithlatest_0".id and "bitemporalproducttablewithlatest_0".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproducttablewithlatest_0".thru_z = DATE\'9999-12-31\') left outer join (select "bitemporalproductclassificationtablewithlatest_1".type as type from BiTemporalProductClassificationTableWithLatest as "bitemporalproductclassificationtablewithlatest_1" where "bitemporalproductclassificationtablewithlatest_1".out_z = TIMESTAMP\'9999-12-31 00:00:00.0000\' and "bitemporalproductclassificationtablewithlatest_1".from_z <= DATE\'2017-06-10\' and "bitemporalproductclassificationtablewithlatest_1".thru_z > DATE\'2017-06-10\') as "bitemporalproductclassificationtablewithlatest_0" on ("bitemporalproducttablewithlatest_0".type = "bitemporalproductclassificationtablewithlatest_0".type)',
                    '%latest: the finder has no latest version of a milestoned table'),
        unsupported("testBiTemporalDateInjectionFromVarReference", f"{_SRC}::testBiTemporalDateInjectionFromVarReference",
                    'select "bitemporalproductclassificationtable_0".type as "type" from OrderTable as "root" left outer join BiTemporalProductTable as "bitemporalproducttable_0" on ("root".prodFk = "bitemporalproducttable_0".id and "bitemporalproducttable_0".in_z <= "root".orderDate and "bitemporalproducttable_0".out_z > "root".orderDate and "bitemporalproducttable_0".from_z <= "root".orderDate and "bitemporalproducttable_0".thru_z > "root".orderDate) left outer join (select "bitemporalproductclassificationtable_1".type as type, "bitemporalproductclassificationtable_1".in_z as in_z, "bitemporalproductclassificationtable_1".out_z as out_z, "bitemporalproductclassificationtable_1".from_z as from_z, "bitemporalproductclassificationtable_1".thru_z as thru_z from BiTemporalProductClassificationTable as "bitemporalproductclassificationtable_1") as "bitemporalproductclassificationtable_0" on ("bitemporalproductclassificationtable_0".in_z <= "root".orderDate and "bitemporalproductclassificationtable_0".out_z > "root".orderDate and "bitemporalproductclassificationtable_0".from_z <= "root".orderDate and "bitemporalproductclassificationtable_0".thru_z > "root".orderDate and "bitemporalproducttable_0".type = "bitemporalproductclassificationtable_0".type)',
                    'a milestoning date taken from a column of the row (the order date)'),
    ],
)


BITEMPORAL_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/milestoning_mapping.md",
    expectations=[
        ported("testBiTemporalPropertyUsageInProject", lambda f: f.find_all([f.bi_temporal_product(processing_time="2017-6-10", business_date="2017-6-9").id_()])),
        ported("testBiTemporalPropertyUsageInProjectPath", lambda f: f.find_all([f.bi_temporal_product(processing_time="2017-6-10", business_date="2017-6-9").id_()])),
        ported("testMultipleBiTemporalPropertyUsageInProject", lambda f: f.find_all([f.bi_temporal_product(processing_time="2017-6-10", business_date="2017-6-9").bi_temporal_classification(processing_time="2017-6-11", business_date="2017-6-10").type_()])),
        ported("testBiTemporalToBiTemporalDatePropagation", lambda f: f.find_all([f.bi_temporal_product(processing_time="2017-6-11", business_date="2017-6-10").bi_temporal_classification().type_()])),
    ],
)


BITEMPORAL_FROM_BUSINESS_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/milestoning_mapping.md",
    expectations=[
        ported("testBusinessToBiTemporalDatePropagation", lambda f: f.find_all("9999-12-29", None, [f.name(), f.bi_temporal_classification(processing_time="9999-12-30").type_()])),
    ],
)


BITEMPORAL_FROM_PROCESSING_SPECS = FinderSpec(
    finder_name="TraderFinder",
    mapping_file="milestoning/tests/milestoning_mapping.md",
    expectations=[
        ported("testProcessingToBiTemporalDatePropagation", lambda f: f.find_all(None, "2015-10-16", [f.kerberos(), f.location(business_date="9999-12-28").place()])),
    ],
)
