"""
Ported from legend-engine core_relational ``tests/mapping/embedded/testInlineEmbeddedTargetIds.pure``.

Inline embedded mappings that share the class mapping of their target.
Mapping: tests/mapping/embedded/inline_bond_detail_mapping.md.
"""
from datafinder import when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST
from datafinder_legend_tests.legend import BACKEND

_SRC = "tests/mapping/embedded/testInlineEmbeddedTargetIds.pure"

INLINE_TARGET_IDS_SPECS = FinderSpec(
    finder_name="BondDetailFinder",
    mapping_file="tests/mapping/embedded/inline_bond_detail_mapping.md",
    expectations=[
        ported("testProjection", lambda f: f.find_all([f.type_(), f.issuer().name(), f.holder().name()])),
        ported("testSubType", lambda f: f.find_all([f.type_(), f.issuer().name()])),
        ported("testFilter", lambda f: f.find_all([f.type_(), f.issuer().name()], f.issuer().name().eq("issuer3"))),
        ported("testDenormWithComplexFilter", lambda f: f.find_all([f.description(), f.issuer().name(), f.holder().name()], f.holder().name().starts_with("holder3").and_(f.description().starts_with("Super")))),
        ported("testGroupBy", lambda f: f.find_all([f.holder().name(), when(f.type_().eq("5 years")).then(5.0).otherwise(1.0).sum()]).group_by(f.holder().name())),
        ported("testGroupByComplexAgg", lambda f: f.find_all([f.holder().name(), when(f.holder().name().starts_with("holder3")).then(5.0).otherwise(1.0).sum()]).group_by(f.holder().name())),
        not_supported("testQualifierProperty", f"{_SRC}::testQualifierProperty",
                    'select "root".BOND_DETAILS as "name", concat("root".ISSUER, cast("root".ISSUER_TYPE as varchar)) as "c2", concat("root".HOLDER, cast("root".HOLDER_TYPE as varchar)) as "c3" from PRODUCT_DENORM as "root" where concat("root".ISSUER, cast("root".ISSUER_TYPE as varchar)) like \'issuer1%\'',
                    QUALIFIED_PROPERTIES + ' Also: and the party type is an enumeration, which the model does not have'),
    ],
)
