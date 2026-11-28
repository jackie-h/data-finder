"""
Ported from legend-engine core_relational ``tests/mapping/embedded/testEmbeddedOtherwiseMapping.pure``.

``Product.bondDetails`` is embedded in the product row for ``description`` and falls back to a join to BOND_DETAIL for
everything else (Legend's ``Otherwise``). Mapping: tests/mapping/embedded/embedded_mapping.md.

The finder does not support an Otherwise embedded mapping: where a query joins the table for one property it reads the embedded property from the
join too, but Legend reads it from the embedded column, so the tests that read such a property are recorded as unsupported. The mapping here is
the embedded columns with an association, which gives the same rows for the tests that read no property both ways.
"""
from datafinder import constant, when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST

_SRC = "tests/mapping/embedded/testEmbeddedOtherwiseMapping.pure"


OTHERWISE_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="tests/mapping/embedded/embedded_mapping.md",
    expectations=[
        ported("otherwiseTestFilter", lambda f: f.find_all([f.name(), f.bond_details().type_()], f.bond_details().type_().eq("5 years"))),
        unsupported("otherwiseTestProjection", f"{_SRC}::otherwiseTestProjection",
                    'select "root".PRODUCT_NAME as "name", "root".BOND_DETAILS as "description", "bond_detail_0".TYPE as "type" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID)',
                    'an Otherwise embedded mapping'),
        unsupported("otherwiseTestDenormWithComplexFilter", f"{_SRC}::otherwiseTestDenormWithComplexFilter",
                    'select "root".PRODUCT_NAME as "name", "bond_detail_0".TYPE as "type" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) where "bond_detail_0".TYPE like \'15%\' and "root".BOND_DETAILS like \'Bond%\'',
                    'an Otherwise embedded mapping'),
        unsupported("otherwiseTestGroupByComplexExpressionEmbeddedAndJoin", f"{_SRC}::otherwiseTestGroupByComplexExpressionEmbeddedAndJoin",
                    'select "root".BOND_DETAILS as "Bond Type", sum(case when "bond_detail_0".TYPE like \'5%\' then cast(5.0 as float) else cast(1.0 as float) end) as "sum" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) group by "Bond Type"',
                    'an Otherwise embedded mapping'),
        ported("testProjectionOtherwise", lambda f: f.find_all([f.name(), f.bond_details().description()])),
        ported("testProjectionOtherwiseDeepTraversal", lambda f: f.find_all([f.bond_details().holder().name()])),
        unsupported("testProjectionOtherwiseNonPrimitive", f"{_SRC}::testProjectionOtherwiseNonPrimitive",
                    'select "root".PRODUCT_NAME as "name", "party_0".name as "holder", "bondclassificationtable_0".type as "type" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) left outer join Party as "party_0" on ("bond_detail_0".HOLDERID = "party_0".id) left outer join BondClassificationTable as "bondclassificationtable_0" on ("root".PRODUCT_ID = "bondclassificationtable_0".PRODUCT_ID)',
                    'an otherwise embedded mapping (testMappingEmbeddedOtherwise3), with a join to a classification table'),
        not_supported("otherwiseTestQualifierProperty", f"{_SRC}::otherwiseTestQualifierProperty",
                    'select "root".PRODUCT_NAME as "name", case when "bond_detail_0".TYPE like \'5%\' then 5 else 0 end as "duration" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) where case when "bond_detail_0".TYPE like \'5%\' then 5 else 0 end = \'5\'',
                    QUALIFIED_PROPERTIES),
        not_supported("otherwiseTestQualifierPropertyExpressionWithPropertyInJoinOnly", f"{_SRC}::otherwiseTestQualifierPropertyExpressionWithPropertyInJoinOnly",
                    'select "root".PRODUCT_NAME as "name", "bond_detail_0".TYPE as "type" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) where "bond_detail_0".TYPE like \'5%\'',
                    QUALIFIED_PROPERTIES),
        not_supported("otherwiseTestQualifierPropertyExpressionWithEmbeddedProperty", f"{_SRC}::otherwiseTestQualifierPropertyExpressionWithEmbeddedProperty",
                    'select "root".PRODUCT_NAME as "name", concat(\'la\', "root".BOND_DETAILS) as "description" from PRODUCT_DENORM as "root" where concat(\'\', "root".BOND_DETAILS) is distinct from \'2\'',
                    QUALIFIED_PROPERTIES),
        not_supported("otherwiseTestQualifierPropertyExpressionWithEmbeddedPropertyandJoinProperty", f"{_SRC}::otherwiseTestQualifierPropertyExpressionWithEmbeddedPropertyandJoinProperty",
                    'select concat("bond_detail_0".TYPE, \' \', "root".BOND_DETAILS) as "fullName" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID)',
                    QUALIFIED_PROPERTIES),
        ported("otherwiseTestComplexExpression", lambda f: f.find_all([f.name(), f.bond_details().type_()],
                                    when(f.bond_details().type_().starts_with("5")).then(True).otherwise(False))),
        unsupported("otherwiseTestComplexExpressionWithEnumMapping", f"{_SRC}::otherwiseTestComplexExpressionWithEnumMapping",
                    'select "root".BOND_STATUS as "status", "bond_detail_0".TYPE as "type" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID) where "root".BOND_STATUS in (\'CLOSED\', \'Closed\')',
                    'no enumeration mapping'),
        unsupported("otherwiseTestEmbeddedToEmbedded", f"{_SRC}::otherwiseTestEmbeddedToEmbedded",
                    'select \'test\' as "name" from PRODUCT_DENORM as "root" left outer join BOND_DETAIL as "bond_detail_0" on ("root".PRODUCT_ID = "bond_detail_0".BOND_ID)',
                    'an otherwise embedded mapping (Otherwise([bondMapping2]:@BondDetailJoin)), whose embedded issuer maps a property to a constant'),
        ported("otherwiseTestFilterExistsOnEmbeddedProperty", lambda f: f.find_all([f.name()], f.bond_details().description().starts_with("Bond"))),
        ported("otherwiseTestProjectExistsOnEmbeddedProperty", lambda f: f.find_all([f.bond_details().description().starts_with("Bond").alias("descriptionExists")])),
        ported("otherwiseTestFilterExistsOnOtherwiseProperty", lambda f: f.find_all([f.name()], f.bond_details().type_().eq("15 years"))),
        ported("otherwiseTestProjectExistsOnOtherwiseProperty", lambda f: f.find_all([f.bond_details().type_().eq("15 years").alias("typeExists")])),
        ported("otherwiseTestGroupBy", lambda f: f.find_all([f.bond_details().type_(), when(f.market().eq("LSE")).then(5.0).otherwise(1.0).sum()]).group_by(f.bond_details().type_())),
        ported("otherwiseTestGroupByComplexAgg", lambda f: f.find_all([f.bond_details().type_(), when(f.bond_details().type_().starts_with("5")).then(5.0).otherwise(1.0).sum()]).group_by(f.bond_details().type_())),
    ],
)
