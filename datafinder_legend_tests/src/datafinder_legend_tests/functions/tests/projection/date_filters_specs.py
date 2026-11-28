"""
Ported from legend-engine core_relational ``functions/tests/projection/testDateFilters.pure``.

Filtering on dates and timestamps.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder import DayOfWeek, constant, first_day_of_this_month, first_day_of_this_quarter, first_day_of_this_year, previous_day_of_week
from datafinder_legend_tests.legend import ported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL
import datetime


DATE_FILTERS_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testDateWithSeconds", lambda f: f.find_all([f.settlement_date_time()],
                                    f.settlement_date_time() > datetime.datetime(2014, 12, 4, 15, 22, 24))),
        ported("testAdjust", lambda f: f.find_all([f.date().alias("date")], f.date().eq(constant(datetime.date(2014, 11, 30)).add_days(1)))),
        ported("testAdjustWithMicroseconds", lambda f: f.find_all([f.settlement_date_time().alias("settlementDateTime")], (f.settlement_date_time() > constant(datetime.datetime(2014, 12, 4, 15, 22, 23)).add_microseconds(123456)).and_(f.settlement_date_time() < constant(datetime.datetime(2014, 12, 4, 15, 22, 23)).add_microseconds(123457)))),
        ported("testFirstDayOfWeek", lambda f: f.find_all([f.date().alias("date")], f.date().first_day_of_week().eq(datetime.date(2017, 9, 18)))),
        ported("testFirstDayOfThisMonth", lambda f: f.find_all([f.date().alias("date")], f.date().eq(first_day_of_this_month()))),
        ported("testFirstDayOfMonth", lambda f: f.find_all([f.date().alias("date")], f.date().first_day_of_month().eq(datetime.date(2017, 2, 1)))),
        ported("testFirstDayOfThisQuarter", lambda f: f.find_all([f.date().alias("date")], f.date().eq(first_day_of_this_quarter()))),
        ported("testFirstDayOfQuarter", lambda f: f.find_all([f.date().alias("date")], f.date().first_day_of_quarter().eq(datetime.date(2017, 4, 1)))),
        ported("testFirstDayOfThisYear", lambda f: f.find_all([f.date().alias("date")], f.date().eq(first_day_of_this_year()))),
        ported("testFirstDayOfYear", lambda f: f.find_all([f.date().alias("date")], f.date().first_day_of_year().eq(datetime.date(2017, 1, 1)))),
        ported("testPreviousDayOfWeek", lambda f: f.find_all([f.date().alias("date")], f.date().eq(previous_day_of_week(DayOfWeek.MONDAY)))),
        ported("testMostRecentDayOfWeekWithDate", lambda f: f.find_all([f.date().alias("date")], f.date().eq(constant(datetime.date(2014, 12, 4)).most_recent_day_of_week(DayOfWeek.MONDAY)))),
        ported("testPreviousDayOfWeekWithDate", lambda f: f.find_all([f.date().alias("date")], f.date().eq(constant(datetime.date(2014, 12, 8)).previous_day_of_week(DayOfWeek.MONDAY)))),
    ],
)
