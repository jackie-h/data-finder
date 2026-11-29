"""
Ported from legend-engine core_relational ``tests/mapping/embedded/testInlineEmbeddedMapping.pure``.

Mapping: tests/mapping/embedded/inline_product_mapping.md.
"""
from datafinder import when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST
from datafinder_legend_tests.legend import BACKEND

_SRC = "tests/mapping/embedded/testInlineEmbeddedMapping.pure"


INLINE_EMBEDDED_MAPPING_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="tests/mapping/embedded/inline_product_mapping.md",
    expectations=[
        ported("testProjection", lambda f: f.find_all([f.name(), f.bond_details().description()])),
        ported("testFilter", lambda f: f.find_all([f.name(), f.bond_details().type_()], f.bond_details().type_().eq("7 weeks"))),
        ported("testDenormWithComplexFilter", lambda f: f.find_all([f.name(), f.bond_details().type_()], f.bond_details().type_().starts_with("5").and_(f.bond_details().description().starts_with("Bond")))),
        ported("testGroupBy", lambda f: f.find_all([f.bond_details().type_(), when(f.market().eq("LSE")).then(5.0).otherwise(1.0).sum()]).group_by(f.bond_details().type_())),
        ported("testGroupByComplexAgg", lambda f: f.find_all([f.bond_details().type_(), when(f.bond_details().type_().starts_with("5")).then(5.0).otherwise(1.0).sum()]).group_by(f.bond_details().type_())),
        not_supported("testQualifierProperty", f"{_SRC}::testQualifierProperty",
                    'select "root".PRODUCT_NAME as "name", case when "root".BOND_TYPE like \'5%\' then 5 else 0 end as "duration" from PRODUCT_DENORM as "root" where case when "root".BOND_TYPE like \'5%\' then 5 else 0 end = \'5\'',
                    QUALIFIED_PROPERTIES),
        unsupported("testInlineEmbeddedMappingWithAssociationFromRootMapping", f"{_SRC}::testInlineEmbeddedMappingWithAssociationFromRootMapping",
                    'select "root".PRODUCT_NAME as "name", "bondclassificationtable_0".type as "bondClassification" from PRODUCT_DENORM as "root" left outer join BondClassificationTable as "bondclassificationtable_0" on ("root".PRODUCT_ID = "bondclassificationtable_0".PRODUCT_ID) where "root".PRODUCT_NAME = \'Product 1\'',
                    'an association with an embedded class at one end (BondDetail, embedded in Product): an association is between classes that have a table of their own'),
    ],
)
