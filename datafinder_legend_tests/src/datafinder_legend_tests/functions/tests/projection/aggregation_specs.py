"""
Ported from legend-engine core_relational ``functions/tests/projection/testAggregation.pure``.

Sub-aggregations over a to-many association: one row per firm, with the aggregate of its employees. Legend
computes these per root object; here the aggregate is grouped by the root explicitly.
Mapping: tests/simple_mapping.md.
"""
from datafinder import when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported

_SRC = "functions/tests/projection/testAggregation.pure"

SUB_AGGREGATION_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSubAggregation", lambda f: f.find_all([f.employees().age().average()]).group_by(f.id_())),
        ported("testSubAggregationWithAnotherSimpleProperty", lambda f: f.find_all([f.legal_name(), f.employees().age().average()]).group_by(f.legal_name())),
        ported("testTwoSubAggregationSameProperty", lambda f: f.find_all([f.employees().last_name().count(), f.employees().age().average()]).group_by(f.id_())),
        ported("testSubAggregationWithMax", lambda f: f.find_all([f.legal_name(), f.employees().age().max()]).group_by(f.legal_name())),
        ported("testSubAggregationWithDeep", lambda f: f.find_all([f.legal_name(), f.employees().locations().place().count()]).group_by(f.legal_name())),
        ported("testSubAggregationWithJoinStrings", lambda f: f.find_all([f.legal_name(), f.employees().first_name().join("^")])),
        ported("testSubAggregationWithJoinStringsOrderBy", lambda f: f.find_all([f.legal_name(), f.employees().first_name().join("^", order_by=[f.employees().last_name().ascending()])])),
        ported("testSubAggregationWithIf", lambda f: f.find_all([f.legal_name(), when(f.employees().last_name().eq("Hill")).then(f.employees().age() / 2).otherwise(1.0).average()])),
        unsupported("testSubAggregationWithTopLevelIf", f"{_SRC}::testSubAggregationWithTopLevelIf",
                    'select case when "root".LEGALNAME = \'Firm X\' then 1 else "firmtable_1".aggCol end as "a" from firmTable as "root" left outer join (select "firmtable_2".ID as ID, avg(1.0 * "persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID)',
                    'a conditional over an aggregate of a to-many association is computed in a derived table'),
        ported("testIsDistinctSubAggregation", lambda f: f.find_all([f.legal_name(), (f.employees().first_name().count_distinct() == f.employees().first_name().count()).alias("IsDistinctFirstName"), (f.employees().last_name().count_distinct() == f.employees().last_name().count()).alias("IsDistinctLastName")]).order_by(f.legal_name().descending())),
        not_supported("testProjectQualifierContainingAggregation", f"{_SRC}::testProjectQualifierContainingAggregation",
                    'select "root".LEGALNAME as "legalName", "firmtable_1".aggCol as "sum" from firmTable as "root" left outer join (select "firmtable_2".ID as ID, sum("persontable_0".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID)',
                    QUALIFIED_PROPERTIES),
        not_supported("testProjectQualifierContainingAggregationWithSubAgg", f"{_SRC}::testProjectQualifierContainingAggregationWithSubAgg",
                    'select "root".LEGALNAME as "legalName", "firmtable_1".aggCol as "count", "firmtable_3".aggCol as "sum" from firmTable as "root" left outer join (select "firmtable_2".ID as ID, count("persontable_0".LASTNAME) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_0" on ("firmtable_2".ID = "persontable_0".FIRMID) group by "firmtable_2".ID) as "firmtable_1" on ("root".ID = "firmtable_1".ID) left outer join (select "firmtable_2".ID as ID, sum("persontable_1".AGE) as aggCol from firmTable as "firmtable_2" left outer join personTable as "persontable_1" on ("firmtable_2".ID = "persontable_1".FIRMID) group by "firmtable_2".ID) as "firmtable_3" on ("root".ID = "firmtable_3".ID)',
                    QUALIFIED_PROPERTIES),
        ported("testDeepSubAggregation", lambda f: f.find_all([f.legal_name(), f.employees().address().name().count(), f.employees().age().average()]).group_by(f.legal_name())),
        ported("testSubAggregationWithDeepAndOverlap_WithColVar", lambda f: f.find_all([f.legal_name().alias("a"), f.employees().last_name().alias("b"), (f.employees().locations().place().count() + 2).alias("c")])),
        unsupported("testDateAggregationWithMax", f"{_SRC}::testDateAggregationWithMax",
                    'select "root".legalName as "legalName", "firmextensiontable_1".aggCol as "birthDateOfOldestEmployee" from firmExtensionTable as "root" left outer join (select "firmextensiontable_2".firmId as firmId, max("persontableextension_0".birthDate) as aggCol from firmExtensionTable as "firmextensiontable_2" left outer join PersonTableExtension as "persontableextension_0" on ("firmextensiontable_2".firmId = "persontableextension_0".FIRMID) group by "firmextensiontable_2".firmId) as "firmextensiontable_1" on ("root".firmId = "firmextensiontable_1".firmId)',
                    'an embedded mapping whose property is a column of a joined table (FirmExtension.employeesExt(birthdate: @FirmExtension_PersonExtension | PersonTableExtension.birthDate)): embedded mapping with a constant or a join in it'),
    ],
)
