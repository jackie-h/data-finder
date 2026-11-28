"""
Ported from legend-engine core_relational ``tds/tests/testTDSProject.pure``.

Projecting columns, with sorting and limits.
Mapping: tests/simple_mapping.md.
"""
import datetime

from datafinder import constant, now
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tds/tests/testTDSProject.pure"


TDS_PROJECT_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testProjectStringColumn", lambda f: f.find_all([f.first_name(), f.first_name().alias("name_again")])),
        ported("testProjectReduceColumns", lambda f: f.find_all([f.first_name()])),
        ported("testProjectFunctionOnStringColumn", lambda f: f.find_all([f.first_name(), f.first_name().length()])),
        ported("testProjectOnDynaFunctionColumn", lambda f: f.find_all([f.first_name(), f.last_name().upper(), f.last_name().upper().length()])),
        ported("testGetNumber", lambda f: f.find_all([f.age()], f.age() > 25).order_by(f.age().ascending())),
        ported("testOptionalLimit_NoValue", lambda f: f.find_all([f.age()]).order_by(f.age().ascending())),
        ported("testOptionalLimit_WithValue", lambda f: f.find_all([f.age()]).order_by(f.age().ascending()).limit(1)),
        ported("testProjectStringLiteral", lambda f: f.find_all([f.first_name(), constant("Hello")])),
        ported("testProjectFunctionOnStringLiteral", lambda f: f.find_all([f.first_name().alias("first_name"), constant("Hello").length().alias("hello_length")])),
        ported("testProjectMultipleFunctions", lambda f: f.find_all([f.first_name(), constant("Hello"), f.first_name().length()])),
        ported("testDateLiteral", lambda f: f.find_all([f.first_name(), constant(datetime.date(2016, 8, 10))])),
        ported("testProjectOnMultiple", lambda f: f.find_all([f.first_name(), f.last_name(), f.first_name().length() + f.last_name().length()])),
        ported("testFilterAfterLimit", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(3).filter(lambda r: r.age > 25)),
        ported("testSortAfterLimit", lambda f: (lambda r: (lambda r2: r2.order_by(r2["age"].descending()))(r.order_by(r["age"].descending()).limit(3)))(f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(3))),
        ported("testLimitAfterLimit", lambda f: f.find_all([f.age().alias("age")]).limit(2).limit(5)),
        ported("testSliceAfterLimit", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(2).slice(2, 100)),
        ported("testLimitAfterSlice", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).slice(1, 3).limit(100)),
        ported("testDropAfterLimit", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(5).offset(2)),
        ported("testLimitAfterDrop", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).offset(2).limit(5)),
        ported("testProjectAndProjectAgain", lambda f: f.find_all([f.first_name(), f.first_name().length(), f.first_name().length() * 2])),
        ported("testHourFunction", lambda f: f.find_all([f.first_name().alias("firstName"), constant(datetime.datetime(2016, 8, 10, 8, 55)).hour().alias("hour")])),
        ported("testProjectEnumFromOpenVariable", lambda f: f.find_all([f.first_name().alias("firstName"), (now().add_days(1) > now()).alias("tomorrowGreaterThanToday")])),
        ported("testProjectWithAdjustFunction", lambda f: f.find_all([f.first_name().alias("firstName"), (now().add_days(1) > now()).alias("tomorrowGreaterThanToday")])),
        ported("testFilterAfterLimit2", lambda f: (lambda r: r.order_by(r["age"].ascending()))(f.find_all([f.age().alias("age")]).limit(3).filter(lambda r: r.age > 25))),
        ported("testTakeAfterLimit", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(2).limit(5)),
        ported("testLimitAfterTake", lambda f: f.find_all([f.age().alias("age")]).order_by(f.age().ascending()).limit(2).limit(5)),
        unsupported('testProjectEnumThenReadWithNonEnumGetterInSecondProject', f"{_SRC}::testProjectEnumThenReadWithNonEnumGetterInSecondProject",
                    'select "root".NAME as "name", "root".TYPE as "type" from addressTable as "root"',
                    'address type is an enumeration, which the model does not have'),
    ],
)
