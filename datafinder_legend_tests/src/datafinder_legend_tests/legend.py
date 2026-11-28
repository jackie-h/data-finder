"""Helpers for porting Legend tests into specs."""
from __future__ import annotations

from datafinder_examples_tests.spec import TestExpectation

BACKEND = "duckdb"

# Differences from Legend that the strict comparison reports. The SQL means the same; the text does not match.
NULL_ORDERING = (
    "Legend runs its tests on H2 with the null ordering HIGH: a missing value is the largest, so it comes first when the order is descending and last when it is "
    "ascending; the finder sorts a missing value as the smallest. The rows are the same, and only where a missing value is among them differs"
)
TIMESTAMP_NANOSECONDS = (
    "the data has a timestamp to the nanosecond (15:22:23.123456789), which H2 keeps and DuckDB rounds down to the microsecond, so a filter on its last digits "
    "finds a row in Legend that the finder does not"
)
DATE_LITERAL_AS_TEXT = (
    "Legend's H2 form of the SQL writes the date literal as the text '2016-08-10', so its column is text; the finder's is a date"
)
SUB_AGGREGATION_SHAPE = (
    "Legend aggregates a to-many association per root object in a derived table joined back to the root; here the "
    "aggregate is grouped by the root explicitly, which returns the same rows"
)
FILTERED_STEP_BELOW_A_FILTERED_STEP = (
    "Legend reads a filtered step below another filtered step from a derived table of its filtered rows; the finder puts the "
    "condition in the ON of its join, which returns the same rows"
)
EXISTS_THROUGH_A_FILTERED_STEP = (
    "Legend repeats the filter of the step and reads whether the step below it has a row through a derived table of distinct rows; the "
    "finder joins the filtered step and the one below it and tests the key, which returns the same rows"
)
RESTRICT_AFTER_GROUP_BY = (
    "Legend restricts the columns of a group by in a derived table around it; here the group by selects only the "
    "columns that are kept, which returns the same rows"
)
# Known-gap keys are backend names. This one marks a gap in the rows a query returns rather than in its SQL.
ROWS = f"{BACKEND}/rows"
NULL_ORDER = f"{BACKEND}/null_order"

TYPED_DATE_LITERAL = (
    "Legend writes a date or datetime constant as a typed literal, DATE'2015-10-16' or TIMESTAMP'2014-12-04 15:22:24', where the finder writes "
    "a plain string in a filter or a milestoning condition, which the database reads as the type of the column it is compared with"
)
FLOAT_LITERAL_CAST = (
    "Legend writes a decimal constant as cast(1.0 as float), so that the arithmetic around it is in floating point; the finder writes the "
    "constant, 1.0, which is a decimal in DuckDB"
)

DISTINCT_QUERY_JOIN_INSIDE = (
    "a property that a distinct mapping takes through a join is read from the join inside the distinct query, which holds it; "
    "Legend joins to that table again outside the sub select, which gives the same value for each row the distinct keeps"
)
DISTINCT_QUERY_FILTER_ON_JOIN = (
    "a filter on the joined side of a distinct mapping is a condition on the joined sub select, which a left outer join keeps "
    "to the rows that match it; Legend writes it as an exists over a second copy of the sub select, which keeps the same rows"
)

FILTER_REPEATED_IN_CLASS_FILTER = (
    "Legend writes a filter on the class both outside and inside the derived table that holds the class mapping's ~filter; the "
    "finder writes it once, outside, which keeps the same rows"
)

LIMIT_OF_LIMIT = (
    "a limit on rows that were already limited or offset is the one limit of the rows kept, in one select; Legend nests the first "
    "limit in a subselect and limits that, which returns the same rows"
)

SPECIAL_UNION_FILTERS = (
    "Legend selects only the columns the query reads from each set and writes a filter or a join on the union into each of its "
    "selects; the finder's union selects each set's key columns and its set id, and the filter and the join are over the union, "
    "which keeps the same rows"
)

GROUP_BY_QUERY_SUBSELECT = (
    "a class mapping ~groupBy is a query here, which is read as a derived table; Legend writes the group by into the select that reads "
    "the table, and a filter on an aggregate over a derived table of it, so the finder's SQL has a level of select of its own, which "
    "keeps the same rows"
)


AGGREGATE_COLUMN_QUALIFIED = (
    "Legend writes the column an aggregate reads from a derived table unqualified, listagg(\"lastName\", '*'); the finder qualifies it with "
    "the alias of the derived table, which is the same column"
)

JOIN_KEPT_AFTER_RESTRICT = (
    "Legend cuts the join to a column that a restrict drops out of the query; the finder keeps the join in the derived table the restrict "
    "reads, and counts a column where Legend counts rows, which are the same where the column is not null"
)

DATE_ARITHMETIC_SHAPE = (
    "Legend writes a date moved or cut to a period with dateadd and day arithmetic, and today as now(); the finder writes INTERVAL, DATE_TRUNC "
    "and CURRENT_DATE, which are the same dates"
)

DAY_NAME_FUNCTION = (
    "Legend writes the name of the day as formatdatetime(x, 'EEEE'); the finder writes DAYNAME(x), which is the same name"
)

DATE_PART_TRUNCATE = (
    "Legend writes the date of a datetime as cast(truncate(x) as date); the finder writes cast(date_trunc('day', x) as date), which is the same date"
)

TIMESTAMP_LITERAL_FRACTION = (
    "Legend writes a datetime constant with its fraction of a second, TIMESTAMP'2016-08-10 08:55:00.0'; the finder writes it without a zero "
    "fraction, TIMESTAMP '2016-08-10 08:55:00', which is the same instant"
)

CLASS_FILTER_AS_QUERY = (
    "a class mapping ~filter is a query here, which is read as a derived table; Legend adds its condition to the WHERE of the query "
    "that reads the class, so the finder has one more level of subselect, which keeps the same rows"
)

CLASS_MAPPED_TO_QUERY_OVER_VIEW = (
    "Legend maps a property to a column of a joined view, and joins the view where the property is read; here a property cannot read a joined "
    "table, so the class is mapped to a query that joins the view, and the finder reads the class as a derived table with the view inside it. "
    "The rows are the same"
)

VIEW_FILTER_OUTSIDE = (
    "Legend writes the condition on a property of a view of distinct rows inside the view as well as outside it; the finder writes it once, "
    "outside the view, on the column of the derived table. A condition on a column of distinct rows keeps the same rows either way"
)

DISTINCT_OVER_WINDOW_IN_ONE_SELECT = (
    "Legend writes a window function in a select of its own and takes the distinct of that select outside it; the finder writes both in one "
    "select, SELECT DISTINCT ... OVER (...), where the window is worked out before the distinct, which keeps the same rows"
)

EXISTS_FILTER_SUB_SELECT_NOT_DISTINCT = (
    "Legend reads whether a to-many step that has a filter through another step has a row through a DISTINCT sub-select; the finder's sub-select "
    "is not DISTINCT, so a parent with several rows that hold is repeated (the data has one, so the rows are the same). The finder is fixed "
    "in a change that is not merged yet; remove this gap with it"
)

JOIN_OF_SEVERAL_OPERATIONS = (
    "Legend's join to the exchange is exchange = name OR (exchange IS NULL AND name IS NULL), which also joins a NULL exchange to a NULL name, "
    "and it reads the milestoned classification and exchange through derived tables of the rows at the date, with the dates as typed literals; "
    "a join here is on its key columns, so the finder joins on equality and puts the dates in the ON of each join. The data has no row with a "
    "NULL exchange beside an exchange of a NULL name, so the rows are the same"
)

DISTINCT_COUNT_QUALIFIED = (
    "Legend writes count(distinct(\"lastName\")) with the column unqualified; the finder qualifies it with the alias of the derived table "
    "it reads, which is the same column"
)

UNION_WITH_KEY_COLUMNS = (
    "Legend selects the key of each set implementation into the union, padded with null for the other set (pk_0_0, pk_0_1) so the rows of "
    "the two sets stay apart; the finder's union selects the columns each set gives and the id of its set in _set, which keeps them apart"
)

UNION_SETS_BY_NUMBER = (
    "Legend selects each set's key and milestoning columns, padded with null for the other sets, and joins each pair of sets through "
    "its own join and link tables; the finder gives each row the id of its set in _set and joins the unions on the pairs of sets that the "
    "association names, so its SQL has no padding and no link tables. The rows are the same"
)

VIEW_ON_VIEW_ALL_COLUMNS = (
    UNION_SETS_BY_NUMBER + ". Legend's view on a view selects two columns of the view it reads; a set of the finder selects every column of it, "
    "because the view reads distinct rows, so every column is its key"
)

UNION_JOINED_PER_USE = (
    "Legend joins the union of a navigation once for each place it is used, here once for the filter and again, with its keys, for the "
    "projected property; the finder joins it once and reads both from it. The rows are the same"
)

DATE_DIFF_AS_SUBTRACTION = (
    "Legend writes the days between two dates as datediff(day, a, b); the finder's SQL is Postgres, where it is EXTRACT(DAY FROM "
    "CAST(CAST(b AS DATE) AS TIMESTAMP) - CAST(CAST(a AS DATE) AS TIMESTAMP)), which counts the same days"
)

PERCENTILE_AS_DOUBLE = (
    "Legend writes the fraction of a percentile as cast(0.9 as float) and orders the values as they are; the finder writes the fraction as it "
    "is and, for percentile_cont, which interpolates, orders the values as a double, which is the same value"
)



STRING_AGG_ORDER = (
    "the order in which a string aggregate joins its values is not defined by SQL; Legend's test asserts the order H2 happens to give, "
    "'GS-Mod-S1*GS-Mod-S2', where DuckDB, and so the finder, gives 'GS-Mod-S2*GS-Mod-S1'. The same values are joined"
)
DAY_OF_WEEK_NUMBER_FROM_SUNDAY_AS_ONE = (
    "Legend's test asserts the numbers H2's extract(dow ...) gives, which count from Sunday as 1 (Monday is 2); the finder's day of the "
    "week number counts from Sunday as 0 (Monday is 1), as DuckDB and PostgreSQL do. The days are the same"
)
DAY_OF_WEEK_NUMBER = (
    "Legend numbers the days from Sunday with extract(dow ...) (Sunday is 0); the finder's day of the week is the ISO day, so the Sunday-based "
    "number is that day with the 7 of Sunday as 0, in a CASE"
)

FLOAT_AVERAGE = (
    "Legend writes avg(1.0 * x) so an integer column averages as a float; the column is already a float, so the finder "
    "writes avg(x)"
)
FLOAT_DIVISION = (
    "Legend writes x / y as (1.0 * x) / y so integer columns divide as floats; the column is already a float, so the "
    "finder writes x / y"
)
DECIMAL_LITERAL_CAST = (
    "Legend casts a decimal literal, cast(1.0 as Decimal(32,16)); the finder writes the literal"
)
DATETIME_MILESTONING_DATE = (
    "a DateTime given as a milestoning date is written by Legend as `cast(truncate('2015-08-26 02:00:00') as date)`; the "
    "finder works out the date itself and writes `'2015-08-26'`, which is the same date"
)
PROCESSING_SNAPSHOT_DATETIME = (
    "a DateTime given to a processing snapshot is written by Legend as `cast(truncate('2015-08-26 02:00:00') as date)`; the "
    "finder keeps the whole datetime and writes `'2015-08-26 02:00:00'`"
)
SECOND_JOIN_FOR_PROJECTED_MILESTONED_PROPERTY = (
    "when a milestoned step reached through another is used in both the filter and the projection, Legend joins its table a second time "
    "through a derived table that holds its milestoning to read the projected column; the finder joins its table a second time too, with "
    "the milestoning in the ON clause, which returns the same rows"
)
ISOLATED_MILESTONED_JOIN = (
    "Legend reads a milestoned table that is joined from another milestoned table through a derived table holding its "
    "milestoning filter; the finder puts that filter in the join's ON clause, which keeps the same rows because the "
    "join is a left outer join"
)
ISOLATED_JOIN_DATE_ADDED = (
    ISOLATED_MILESTONED_JOIN + "; and a date that is the milestoning date plus a day Legend writes as dateadd(DAY, 1, date), where the finder writes the date it is"
)

MAP_NAVIGATION = (
    "Legend reads the class a navigation reaches (map) as a join with the milestoning of the class in the WHERE, and names its aliases after the "
    "dates; the finder reads the navigation as a left outer join that has the milestoning in its ON, and the rows of the class that are there "
    "are those that have one"
)

RENAME_IN_THE_SELECT = (
    "Legend wraps renameColumns in a select of its own, selecting each column again under its new name; the finder names the columns in the select that "
    "reads them, so it has one level fewer, which keeps the same rows"
)

COUNT_OF_ONE = (
    "Legend counts the rows of a select as count(1); the finder writes count(*), which is the same count"
)

DATE_IN_LIST_UNTYPED = (
    "Legend writes the dates of an IN list as DATE'...' literals; the finder writes them as text, which compares as the same dates"
)

UNUSED_AGGREGATE_DROPPED = (
    "Legend drops an aggregate that a restrict does not keep (max age) from the select that groups; the finder keeps the columns of the group by and "
    "selects the ones that are kept over it"
)

JOIN_SELECT_STAR = (
    "Legend reads the two sides of a join with select *; the finder lists the columns of each side, which are the same columns"
)

LEFT_JOIN_ORDER = (
    "Legend writes the left joins of a query in the order its filter and projection first reach them; the finder writes "
    "them in the order of the projection and then the filter. Left joins that do not depend on one another return the "
    "same rows in either order"
)
AGGREGATE_IN_DERIVED_TABLE = (
    "when a query projects an aggregate of a to-many navigation beside plain columns, Legend aggregates in a derived "
    "table grouped by the root's keys and joins it back to the root; the finder groups the one query by the root's keys, "
    "which returns one row per root row with the same aggregate"
)
EXISTS_SUB_SELECT_ORDER = (
    "for a to-many step that is only asked about, Legend writes the sub-select's milestoning before its property filter and "
    "joins the sub-select before the join that reads values through the same step; the finder writes the property filter "
    "first and the sub-select after the other join. And-ed conditions and independent left joins give the same rows in "
    "either order"
)
CORRELATED_EXISTS = (
    "when a query only filters on a to-many step, Legend writes `not (not exists (select 1 ... where child.fk = root.id))`; the "
    "finder joins a DISTINCT sub-select of the child's join column and tests it is not null, which returns the same rows"
)
EXISTS_ON_TO_ONE_STEP = (
    "Legend reads exists on a step that is declared to-one through a DISTINCT sub-select as it does for a to-many step; the "
    "finder keeps a to-one step as a join, which cannot repeat a row and so returns the same rows"
)
EXISTS_COLUMN_SUB_SELECT = (
    "when exists is a projected column, Legend's DISTINCT sub-select joins the root table again inside the derived table "
    "to reach the child; the finder's sub-select reads only the child's join column, which gives the same flag"
)
CONCAT_FUNCTION = (
    "Legend writes `+` on text as concat(a, b), which treats a NULL part as empty in DuckDB; the finder writes a || b, "
    "which is NULL when any part is"
)

TDS_FILTER_OPTIONAL_PROPERTY = (
    "Legend filters a projected column after the project (a TDS filter), which it does not guard; the finder filters the "
    "class, so it writes `col IS NOT NULL` before a comparison on an optional property, which changes no row")


def _unsupported_query(finder):
    raise NotImplementedError


def ported(name: str, query) -> TestExpectation:
    """A ported Legend test: the query that must give the rows, and the SQL, that Legend's test gives. They are in the files of the spec (legend_files.py)."""
    return TestExpectation(name=name, query=query)


MILESTONING_ACCESSORS_ON_NON_MILESTONED = (
    "milestoning accessors on a class that is not milestoned are deliberately not supported: a class has the accessors of the milestoning columns "
    "its table maps, and asking for business_from() or business_thru() of one that has none is an error, where Legend gives NULL"
)

QUALIFIED_PROPERTIES = (
    "qualified (derived) properties are deliberately not supported: a class has the properties it maps, and what is computed from them is "
    "written where it is used"
)


USER_DEFINED_FUNCTIONS = (
    "a user defined function (a function written in Pure that the test calls) is deliberately not supported, as a qualified property is: what is computed "
    "is written where it is used"
)


def not_supported(name: str, source: str, legend_sql: str, reason: str) -> TestExpectation:
    """A Legend test of something the finder deliberately does not do, and so will never pass: kept so that it is counted apart from the
    tests that are only not done yet."""
    return TestExpectation(name=name, query=_unsupported_query, source=source,
                           equivalent_sql={BACKEND: legend_sql}, skip_backends={BACKEND: f"unsupported: {reason}"})


def unsupported(name: str, source: str, legend_sql: str, reason: str) -> TestExpectation:
    """A Legend test that cannot be expressed with the finder API yet. Kept so the gap stays visible."""
    return TestExpectation(name=name, query=_unsupported_query, source=source,
                           equivalent_sql={BACKEND: legend_sql}, skip_backends={BACKEND: f"unsupported: {reason}"})


def discover_specs(mapping_file: str) -> list:
    """Every FinderSpec in the ported spec modules (``*_specs``) that runs against ``mapping_file``."""
    import importlib
    import pkgutil

    import datafinder_legend_tests
    from datafinder_examples_tests.spec import FinderSpec

    specs = []
    for module_info in pkgutil.walk_packages(datafinder_legend_tests.__path__, "datafinder_legend_tests."):
        if module_info.name.endswith("_specs"):
            module = importlib.import_module(module_info.name)
            specs.extend(v for v in vars(module).values() if isinstance(v, FinderSpec) and v.mapping_file == mapping_file)
    return specs
