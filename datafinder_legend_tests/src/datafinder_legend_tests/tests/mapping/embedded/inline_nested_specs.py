"""
Ported from legend-engine core_relational ``tests/mapping/embedded/testInlineEmbeddedNested.pure``.

Inline embedded mappings nested in a class mapped to the denormalised table.
Mapping: tests/mapping/embedded/inline_bond_detail_mapping.md.
"""
from datafinder import when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST
from datafinder_legend_tests.legend import BACKEND

_SRC = "tests/mapping/embedded/testInlineEmbeddedNested.pure"

INLINE_NESTED_SPECS = FinderSpec(
    finder_name="BondDetailFinder",
    mapping_file="tests/mapping/embedded/inline_bond_detail_mapping.md",
    expectations=[
        ported("testProjection", lambda f: f.find_all([f.type_(), f.issuer().name(), f.issuer().address().name()])),
        ported("testFilter", lambda f: f.find_all([f.type_(), f.issuer().address().name()], f.issuer().address().name().eq("addressi1"))),
        ported("testDenormWithComplexFilter", lambda f: f.find_all([f.description(), f.issuer().address().name()], f.issuer().address().name().ends_with("i1").and_(f.description().starts_with("Bond")))),
        ported("testGroupBy", lambda f: f.find_all([f.holder().address().name(), when(f.type_().eq("5 years")).then(5.0).otherwise(1.0).sum()]).group_by(f.holder().address().name())),
        ported("testGroupByComplexAgg", lambda f: f.find_all([f.holder().address().name(), when(f.holder().address().name().starts_with("addressh1")).then(5.0).otherwise(1.0).sum()]).group_by(f.holder().address().name())),
        not_supported("testQualifierProperty", f"{_SRC}::testQualifierProperty",
                    'select "root".BOND_DETAILS as "name", concat(\'D:\', "root".ISSUER_ADDRESS_NAME) as "c2", concat(\'D:\', "root".HOLDER_ADDRESS_NAME) as "c3" from PRODUCT_DENORM as "root" where concat(\'D:\', "root".ISSUER_ADDRESS_NAME) like \'D:addressi1%\'',
                    QUALIFIED_PROPERTIES),
        ported("testInlineInEmbedded", lambda f: f.find_all([f.type_(), f.issuer().address().name(), f.holder().address().name()], f.holder().address().name().eq("addressh1"))),
    ],
)
