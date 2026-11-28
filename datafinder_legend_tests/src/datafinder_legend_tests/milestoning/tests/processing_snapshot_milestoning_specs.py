"""
Ported from legend-engine core_relational ``milestoning/tests/testProcessingSnapshotMilestoning.pure``.

A processing snapshot table has one datetime column holding the processing time each row was taken at, which a
query's processing time must equal. Legend's ``Product.all(%date)`` is ``find_all(None, date, ...)``, its
``allVersionsInRange(from, to)`` is ``find_for_processing_range(from, to, None, ...)``, and an ``Order`` has no
milestoning, so a query of orders takes no time: the time is given to the property,
``f.processing_temporal_product(processing_time=...)``, as in Legend's ``$o.processingTemporalProduct(%date)``.

Legend's ``snapshotDate`` is a DATE, so it writes the date and cuts a DateTime to its date. A processing time here is a
whole datetime, so a date is midnight and a DateTime is kept as given: the SQL differs in how the literal is written, and
a DateTime with a time of day finds no row where Legend's truncated date finds one.
Not ported: and a range on a navigation that differs from the root's.
Mapping: milestoning/tests/processing_snapshot_mapping.md.
"""
import datetime

from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL

_SRC = "milestoning/tests/testProcessingSnapshotMilestoning.pure"


def _product_at(f, time, columns_and_filter):
    """The orders' product as of ``time``: the one step is used for the filter and the columns, as in Legend's
    ``$o.processingTemporalProduct(%date)`` that is written twice."""
    columns, condition = columns_and_filter(f.processing_temporal_product(processing_time=time))
    return f.find_all(columns, condition)
_MAPPING = "milestoning/tests/processing_snapshot_mapping.md"
_T = datetime.datetime(2015, 8, 26, 2, 0, 0)

PROCESSING_SNAPSHOT_PRODUCT_SPECS = FinderSpec(
    finder_name="ProcessingTemporalProductFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testQueryOnTemporalRoot", lambda f: f.find_all(None, "2015-08-26", [f.id_()], f.name().eq("ProductName1"))),
        ported("testQueryWithPropagationOnTemporalRoot", lambda f: f.find_all(None, "2015-08-26", [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testAllVersionInRangeForProcessingSnapshotMilestoning", lambda f: f.find_for_processing_range("2012-01-01", "2016-01-01", None, [f.id_()], f.name().eq("ProductName1"))),
        unsupported("testProcessingSnapshotRangeQueryOnProperty", f"{_SRC}::testProcessingSnapshotRangeQueryOnProperty",
                    'select distinct "productclassificationtablewithprocessingsnapshotmilestoning_0".type as "type" from ProductTableWithProcessingSnapshotMilestoning as "root" left outer join ProductClassificationTableWithProcessingSnapshotMilestoning as "productclassificationtablewithprocessingsnapshotmilestoning_0" on ("root".type = "productclassificationtablewithprocessingsnapshotmilestoning_0".type and "productclassificationtablewithprocessingsnapshotmilestoning_0".snapshotDate >= DATE\'2015-01-01\' and "productclassificationtablewithprocessingsnapshotmilestoning_0".snapshotDate <= DATE\'2015-09-01\') where "productclassificationtablewithprocessingsnapshotmilestoning_0".type = \'STOCK\'',
                    "a range on a navigation that differs from the root's"),
        ported("testProcessingSnapshotRangeQueryOnRootAndProperty", lambda f: f.find_for_processing_range("2015-01-01", "2015-09-01", None, [f.classification().type_()], f.classification().type_().eq("STOCK")).distinct()),
        ported("testDateTimeMilestoningParam", lambda f: f.find_all(None, _T, [f.id_()], f.name().eq("ProductName1"))),
        ported("testDateTimeVariableMilestoningParam", lambda f: f.find_all(None, _T, [f.id_()], f.name().eq("ProductName1"))),
        ported("testDateTimeMilestoningParamPropagation", lambda f: f.find_all(None, _T, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeVariableMilestoningParamPropagation", lambda f: f.find_all(None, _T, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
    ],
)

PROCESSING_SNAPSHOT_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file=_MAPPING,
    expectations=[
        ported("testQueryOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.id_()], p.name().eq("ProductName1")))),
        ported("testQueryWithPropagationOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.classification().type_()], p.classification().description().eq("STOCK DESC-V2")))),
    ],
)


PROCESSING_SNAPSHOT_UNION_PRODUCT_SPECS = FinderSpec(
    finder_name="ProcessingTemporalProductFinder",
    mapping_file="milestoning/tests/processing_snapshot_union_mapping.md",
    expectations=[
        ported("testUnionQueryOnTemporalRoot", lambda f: f.find_all(None, "2015-08-26", [f.id_()], f.name().eq("ProductName1"))),
        ported("testUnionQueryWithPropagationOnTemporalRoot", lambda f: f.find_all(None, "2015-08-26", [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeMilestoningParamUnion", lambda f: f.find_all(None, _T, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
        ported("testDateTimeVariableMilestoningParamUnion", lambda f: f.find_all(None, _T, [f.classification().type_()], f.classification().description().eq("STOCK DESC-V2"))),
    ],
)


PROCESSING_SNAPSHOT_UNION_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/processing_snapshot_union_mapping.md",
    expectations=[
        ported("testUnionQueryOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.id_()], p.name().eq("ProductName1")))),
        ported("testUnionQueryWithPropagationOnNonTemporalRootWithTemporalProperty", lambda f: _product_at(f, "2015-08-26", lambda p: ([p.classification().type_()], p.classification().description().eq("STOCK DESC-V2")))),
    ],
)
