"""
Ported from legend-engine core_relational ``milestoning/tests/testBusinessSnapshotMilestoning.pure``.

A business snapshot table has one business date column, which a query's business date must equal. Legend's
``Product.all(%date)`` is ``find_all(date, None, ...)`` and its ``allVersionsInRange(from, to)`` is
``find_for_date_range(from, to, None, ...)``. An ``Order`` has no milestoning, so a query of orders takes no date: the date is given
to the property, ``f.product(business_date=...)``, as in Legend's ``$o.product(%date)``. Not ported: and a range on a navigation that differs from the root's.
Mapping: milestoning/tests/business_snapshot_mapping.md.
"""
import datetime

from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL

_SRC = "milestoning/tests/testBusinessSnapshotMilestoning.pure"


def _product_at(f, date, columns_and_filter):
    """The orders' product as of ``date``: the one step is used for the filter and the columns, as in Legend's
    ``$o.product(%date)`` that is written twice."""
    columns, condition = columns_and_filter(f.product(business_date=date))
    return f.find_all(columns, condition)
_MAPPING = "milestoning/tests/business_snapshot_mapping.md"

BUSINESS_SNAPSHOT_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testQueryOnTemporalRoot", lambda f: f.find_all("2015-08-26", None, [f.id_()], f.name().eq("ProductName1"))),
        ported("testQueryWithPropagationOnTemporalRoot", lambda f: f.find_all("2015-08-26", None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testAllVersionInRangeForBuisnessSnapshotMilestoning", lambda f: f.find_for_date_range("2012-01-01", "2016-01-01", None, [f.id_()], f.name().eq("ProductName1"))),
        unsupported("testBuisnessSnapshotRangeQueryOnProperty", f"{_SRC}::testBuisnessSnapshotRangeQueryOnProperty",
                    'select distinct "productclassificationtablewithbusinesssnapshotmilestoning_0".type as "type" from ProductTableWithBusinessSnapshotMilestoning as "root" left outer join ProductClassificationTableWithBusinessSnapshotMilestoning as "productclassificationtablewithbusinesssnapshotmilestoning_0" on ("root".type = "productclassificationtablewithbusinesssnapshotmilestoning_0".type and "productclassificationtablewithbusinesssnapshotmilestoning_0".snapshotDate >= DATE\'2015-01-01\' and "productclassificationtablewithbusinesssnapshotmilestoning_0".snapshotDate <= DATE\'2015-09-01\') where "productclassificationtablewithbusinesssnapshotmilestoning_0".type = \'STOCK\'',
                    "a date range on a navigation (classificationAllVersionsInRange), apart from the root's"),
        ported("testBuisnessSnapshotRangeQueryOnRootAndProperty", lambda f: f.find_for_date_range("2015-01-01", "2015-09-01", None, [f.classification().type_()], f.classification().type_().eq("STOCK")).distinct()),
        ported("testDateTimeMilestoningParam", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.id_()], f.name().eq("ProductName1"))),
        ported("testDateTimeVariableMilestoningParam", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.id_()], f.name().eq("ProductName1"))),
        ported("testDateTimeMilestoningParamPropagation", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeVariableMilestoningParamPropagation", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
    ],
)

BUSINESS_SNAPSHOT_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testQueryOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.id_()], p.name().eq("ProductName1")))),
        ported("testQueryWithPropagationOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.classification().type_()], p.classification().description().eq("STOCK DESC-V2")))),
    ],
)


BUSINESS_SNAPSHOT_UNION_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_snapshot_union_mapping.md",
    expectations=[
        ported("testUnionQueryOnTemporalRoot", lambda f: f.find_all("2015-08-26", None, [f.id_()], f.name().eq("ProductName1"))),
        ported("testUnionQueryWithPropagationOnTemporalRoot", lambda f: f.find_all("2015-08-26", None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeMilestoningParamUnion", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeVariableMilestoningParamUnion", lambda f: f.find_all(datetime.datetime(2015, 8, 26, 2, 0, 0), None, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
    ],
)


BUSINESS_SNAPSHOT_UNION_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/business_snapshot_union_mapping.md",
    expectations=[
        ported("testUnionQueryOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.id_()], p.name().eq("ProductName1")))),
        ported("testUnionQueryWithPropagationOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.classification().type_()], p.classification().description().eq("STOCK DESC-V2")))),
    ],
)
