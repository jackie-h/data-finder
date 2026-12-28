"""Puts every difference of DIFFERENCES.<backend>.md into one cause, and writes DIFFERENCES.<backend>.causes.md.

    uv run tools/categorize_differences.py [duckdb|postgres]

A cause is the first rule that matches (RULES, in order). A difference that no rule matches stops the run, so the causes always add up to
the number of differences. Each cause has a kind, which says what could be done about it:

  translation   the Pure that we generate could say it another way (a gap in generate_legend_tests.py)
  legend        Legend has no function, no grammar or no SQL for it, or fails on it: nothing we write can change it
  semantics     Legend runs the query and means something else by it: the rows differ by design, and the report is the record
  harness       the PostgreSQL schema or run of this project, not Legend and not the finder
  finder        the finder refuses the query before it is run, as the spec expects, and Legend runs it (not a defect of either)
  unexplained   not looked at yet
"""
import re
import sys
import xml.etree.ElementTree as ET
from collections import OrderedDict, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load(backend: str) -> list[dict]:
    """Every failing spec of the last run of the backend, with Legend's whole message (the report cuts it at 400 characters)."""
    sys.argv[1:2] = [backend]
    sys.path.insert(0, str(ROOT / "tools"))
    import importlib

    import differences_report as report

    importlib.reload(report)  # it reads the backend from the arguments when it is imported
    specs = report._specs()
    found = []
    for path in sorted(report.REPORTS.glob("TEST-*.xml")):
        for case in ET.parse(path).getroot().iter("testcase"):
            problem = case.find("failure") if case.find("failure") is not None else case.find("error")
            spec = specs.get((case.get("classname", "").split(".")[-1], case.get("name", "")))
            if problem is None or spec is None or case.find("skipped") is not None:
                continue
            message = re.sub(r"\s*- Context:.*", "", (problem.get("message") or problem.text or "").strip()).strip()
            lines = message.splitlines() or [""]
            rows = next((line for line in lines if line.startswith("Rows:")), lines[0])
            found.append(dict(category=report._category(message), spec=f"{spec['_group']}/{spec['name']}", expr=spec["query_text"], msg=rows if lines[0].startswith("Columns") is False else lines[0]))
    return found


def rows_of(text: str) -> list[str]:
    return re.findall(r"\[([^\[\]]*)\]", text)


def expected_and_got(msg: str):
    m = re.match(r"Rows: expected (.*) but Legend gave (.*)$", msg)
    if not m:
        return None
    return rows_of(m.group(1)[1:-1] if m.group(1).startswith("[[") else m.group(1)), rows_of(m.group(2)[1:-1] if m.group(2).startswith("[[") else m.group(2))


def has_missing_cell(rows: list[str]) -> bool:
    return any(re.search(r"(^|, )(, |$)", row) or row.endswith(",") for row in rows)


def _rows(d, test):
    pair = expected_and_got(d["msg"])
    return pair is not None and test(*pair)


def _number(cell: str) -> str:
    try:
        return repr(float(cell))
    except ValueError:
        return cell


def _normalised(rows: list[str]) -> list[str]:
    return sorted(", ".join(_number(cell) for cell in row.split(", ")) for row in rows)


def _same_but_order(expected, got):
    """The same rows (a number is the same number in any digits) in another order."""
    return _normalised(expected) == _normalised(got) and expected != got


def _same_but_datetime(expected, got):
    return [re.sub(r" 00:00:00\.0\b", "", row) for row in got] == expected and got != expected


def _same_numbers(expected, got):
    if len(expected) != len(got):
        return False
    for e, g in zip(expected, got):
        ce, cg = e.split(", "), g.split(", ")
        if len(ce) != len(cg):
            return False
        for x, y in zip(ce, cg):
            if x != y:
                try:
                    if float(x) != float(y):
                        return False
                except ValueError:
                    return False
    return expected != got


def _empty_for_boolean(expected, got):
    if len(expected) != len(got):
        return False
    differs = False
    for e, g in zip(expected, got):
        for ce, cg in zip(e.split(", "), g.split(", ")):
            if ce != cg:
                if not (ce in ("true", "false") and cg == ""):
                    return False
                differs = True
    return differs


def msg(pattern):
    return lambda d: re.search(pattern, d["msg"]) is not None


def expr(pattern):
    return lambda d: re.search(pattern, d["expr"]) is not None


def spec(pattern):
    return lambda d: re.search(pattern, d["spec"]) is not None


def all_of(*tests):
    return lambda d: all(t(d) for t in tests)


def category(name):
    return lambda d: d["category"].startswith(name)


_ONLY_OPTIONAL = r"Can't find a match for function '[^']*\[(0\.\.1|\*|N)\]"
_MILESTONED_SUITES = r"^(business_range|schema_milestoning|bitemporal_infinity|null_end_milestoning|table_milestoning|processing_snapshot|sql_queries)"

# (key, kind, title, what it is, test). The first rule that matches a difference is its cause.
RULES: list[tuple[str, str, str, str, object]] = [
    # --- the spec expects the finder to refuse the query, and Legend runs it
    ("finder_refuses", "finder", "The spec expects the finder to refuse the query; Legend runs it",
     "The finder checks these before it sends anything (NaN, an empty list for `is_in`, a malformed date, a `having` before a `group_by`). Legend has no such checks.",
     category("The spec expects an error")),

    # --- the translation of a date given to a navigation
    ("dated_navigation", "translation", "A date given to a navigation is written as a filter on a property named processing_time",
     "`accounts(processing_time=...)` becomes `$x.accounts->filter(e|$e.processing_time == '...')`. The class has no such property, and Legend says the milestoned property needs its date "
     "(or that it can't find the property). The date belongs in the arguments of the property, as `accounts(%2024-09-01T12:00:00)`.",
     lambda d: "is milestoned with stereotypes" in d["msg"] or "Can't find property 'processing_time'" in d["msg"]),
    ("no_arg_milestoned", "translation", "A milestoned property read with no date inside an exists or a filter",
     "Legend says `No-Arg milestoned property`: the property is read with no date in a place that needs one (an `exists`, or a filter of the step).",
     msg(r"No-Arg milestoned property")),

    # --- the PostgreSQL schema of this project
    ("pg_mixed_case_column", "harness", "A milestoning column with a mixed-case name does not exist on PostgreSQL",
     "The PostgreSQL schema of this project makes `\"snapshotDate\"` and `\"DATE\"` with quotes, so the names keep their case, and Legend writes the milestoning column unquoted (`root.snapshotdate`), "
     "which PostgreSQL reads as lower case. The specs' own DDL has no quotes, so PostgreSQL folds the names to lower case there.",
     msg(r"column [\w.]*(snapshotdate|date) does not exist")),

    # --- a date or datetime written as text
    ("date_as_text", "translation", "A date or datetime written as text is compared with a date column",
     "The finder reads `start_date() > \"2020-02-29\"` as a date. The Pure that we write compares a date with a string: Pure has no such function, and PostgreSQL has no `date = text` "
     "(DuckDB converts it, so it passes there). The text should be written as a date literal.",
     lambda d: re.search(r"greaterThan|lessThan|greaterThanEqual|lessThanEqual", d["msg"]) and re.search(r"(Date|DateTime|StrictDate)\[\d\],String\[1\]\)", d["msg"]) is not None
     or re.search(r"operator does not exist: (timestamp( with(out)? time zone)?|date) (=|<>) text", d["msg"]) is not None
     or re.search(r"Can't find a match for function '(greaterThanEqual|lessThan|lessThanEqual|greaterThan)\(DateTime\[0\.\.1\],String\[1\]\)", d["msg"]) is not None),

    # --- a value that can be missing, or many, given to a function that takes one
    ("optional_to_function", "translation", "A property that can be missing (or is to-many) is given to a function that takes exactly one value",
     "Pure's `length`, `toUpper`, `adjust`, `dayOfMonth`, `and`, `or` and the comparisons take a `[1]`: the property is `[0..1]` (or `[*]` through an association), so Legend finds no such function. "
     "The Pure that we write would need `->toOne()` (or a `->at(0)`), which the finder does not say, because a missing value is false or missing in SQL.",
     lambda d: re.search(_ONLY_OPTIONAL, d["msg"]) is not None or "Collection element must have a multiplicity" in d["msg"]),

    ("function_of_wrong_type", "translation", "A function is applied to a column of another type in the Pure that we write",
     "`length(Integer)`: the finder applies `length` to the text column that the step before renamed, and the Pure names the numeric column of the result.",
     msg(r"Can't find a match for function 'length\(Integer")),

    # --- Legend has no such function, grammar or SQL
    ("no_function", "legend", "Pure has no such function for these types",
     "`mod` of a float, `*` of a string, `round` of an integer to the tens, `microsecond`, a `minus` of a datetime, an `over()` with no order, a `lessThan` of a float and an integer.",
     msg(r"Can't find a match for function '(mod|times|round|minus|over|lessThan|greaterThanEqual|lessThanEqual|filter|in|firstDayOfMonth|length)\(|Function does not exist")),
    ("for_all", "legend", "all() and any() of a column (`forAll`) have no SQL in Legend",
     "The relational SQL generator has no `forAll` in its function registry.",
     msg(r"enum value 'forAll'")),
    ("qualify", "legend", "A filter on a window function (QUALIFY) is not supported",
     "Legend says `QUALIFY grammar is not supported`.", msg(r"QUALIFY grammar")),
    ("all_versions_in_range", "legend", "allVersionsInRange is not supported for this table",
     "The date and processing ranges (`find_for_date_range`, `find_for_processing_range`).", msg(r"allVersionsInRange.*is not supported")),
    ("legend_milestoning_error", "legend", "Legend fails in its milestoning code on a bitemporal query",
     "`milestoning.pure line 1106`: `The system is trying to get an element at offset 1 where the collection is of size 1`.", msg(r"milestoning\.pure line:1106")),
    ("day_of_week_functions", "legend", "most_recent_day_of_week and previous_day_of_week are not supported in a select",
     "Legend says `[unsupported-api] The function 'mostRecentDayOfWeek' (state: [Select, false]) is not supported yet` (and `previousDayOfWeek`): Pure has them, and the relational SQL has no translation.",
     msg(r"unsupported-api")),
    ("q22_unexplained", "unexplained", "TPC-H Q22: no rows on DuckDB, a division by zero on PostgreSQL",
     "Not looked at yet. The query counts and sums the customers whose balance is above the average balance of a subquery.",
     spec(r"tpch_bih_customer/Q22$")),
    ("pg_interval_extension", "legend", "Legend's SQL fails on an interval (a datetime minus a datetime, compared or tested)",
     "`postgresExtension.pure`: offset -1 in a collection of 8, for an interval in a `when`; `duckdbExtension.pure`: `Cannot cast a collection`; and `trunc(interval)` for the difference of datetimes, which PostgreSQL has no function for.",
     msg(r"postgresExtension\.pure|duckdbExtension\.pure|function trunc\(interval\)|operator does not exist: interval")),
    ("no_primary_key", "legend", "A to-many aggregate needs a primary key on the table",
     "Legend says there is no primary key defined on the table `employees`; the spec is for a table with no key.", msg(r"no primary key defined")),
    ("sort_to_many", "legend", "A sort or a join of a to-many property inside an aggregate",
     "`'sort' on a to-many relational property is not supported`, and `dyna function [sort] is not registered`.",
     msg(r"'sort' on a to-many|dyna function \[sort\]")),
    ("at_after_to_many", "legend", "->at(...) is supported only after a to-many property",
     "Date parts of a constant (`constant(date(...)).quarter()`), written with an enumeration.", msg(r"at\(\.\.\.\) function is supported only")),
    ("literal_in_view", "legend", "A boolean or a literal in a view or a join is not handled by Legend's grammar or SQL",
     "`unhandled type for value ... Literal`, `Unexpected token 'true'` where the database view has a boolean, and `TableAliasColumn cannot be cast to Operation` for a join on a bare boolean.",
     msg(r"unhandled type for value|Unexpected token 'true'|Cast exception: TableAliasColumn")),
    ("invalid_sql", "legend", "Legend writes SQL that PostgreSQL cannot parse",
     "A comparison inside a comparison is written with no brackets (`approved = rating > 2.0`), and a boolean column that is a condition, a negative interval and a `when` of an `exists` give syntax errors.",
     msg(r"syntax error at")),
    ("pg_evaluation", "legend", "Legend's SQL makes PostgreSQL stop: a negative substring length and a division by zero",
     "`division by zero` in the order PostgreSQL evaluates a condition, and `negative substring length` for `right(0)`.",
     msg(r"division by zero|negative substring length")),

    # --- the column of a sort that the query does not give
    ("window_column_not_in_relation", "translation", "A window function partitions or orders by a column that the query does not give",
     "`rank(partition_by=[category])`, `shift`, `qcut`, `first`, `last` and the running aggregates: Pure's `extend` over a window reads columns of the relation, and `category` was not projected "
     "(Legend says `The column 'Category' can't be found in the relation (Id:Integer[1])`). The translation would project the column first and select the columns after.",
     lambda d: category("Legend sorts by a column of the result only")(d) and re.search(r"\.over\(|\.rank\(|\.shift\(|\.qcut\(|\.first\(|\.last\(|partition_by", d["expr"]) is not None),
    ("chain_column_not_in_relation", "translation", "A step over a result reads a column that the step before it no longer has",
     "`group_by(...).aggregate(...)`, `join`, `extend` and `select` of a result: the Pure that we write for the later step names a column (`price`, `account`, `employeeName`) that the aggregate or "
     "the join has already dropped from the relation. The translation of a chain keeps the columns of the first step, where Pure's relation has only the last step's.",
     lambda d: category("Legend sorts by a column of the result only")(d) and re.search(r"^\(v\d+ :=|\.aggregate\(|\.group_by\(lambda|\.join\(|\.extend\(|\.select\(", d["expr"]) is not None),
    ("sort_not_in_result", "translation", "An order_by of a column that the query does not give, after another order_by",
     "`order_by(symbol).order_by(account().name())`: the second sort is by a column of a join that the query does not project, and the translation does not project it before the sort.",
     category("Legend sorts by a column of the result only")),
    ("column_order", "legend", "The columns come in another order",
     "Legend writes an aggregate's columns after the others.", msg(r"^Columns: expected")),

    # --- the rows differ
    ("order_missing", "semantics", "A missing value sorts last, where the finder sorts it first",
     "Legend writes no `NULLS FIRST`/`NULLS LAST`, so a missing value is where the database puts it. The rows are the same, in another order.",
     lambda d: _rows(d, lambda e, g: _same_but_order(e, g) and (has_missing_cell(e) or has_missing_cell(g) or "missing" in d["spec"]))),
    ("order_other", "semantics", "The same rows in another order",
     "The rows are the same, and the order differs with no missing value in it.",
     lambda d: _rows(d, _same_but_order)),
    ("date_as_datetime", "semantics", "A date comes back as a datetime",
     "`adjust`, `firstDayOfWeek` and the like return a DateTime in Pure, so the date has `00:00:00.0`.",
     lambda d: _rows(d, _same_but_datetime)),
    ("missing_comparison", "semantics", "A comparison with a missing value is missing in Legend, false in the finder",
     "SQL's three-valued logic: `NULL = 'Alice'` is NULL, and the finder says false. The cells that differ are `true`/`false` against an empty cell.",
     lambda d: _rows(d, _empty_for_boolean)),
    ("not_over_missing", "semantics", "A negation over a comparison with a missing value keeps or drops the row the other way",
     "`~(x > 1)` and `~starts_with(...)` of a missing value: the finder keeps the rows by the rule that a missing value fails every test, Legend by SQL's NOT of NULL.",
     spec(r"not_over|not_contains")),
    ("wildcard_in_text", "semantics", "A `%`, `_` or `\\` in the text of contains, starts_with or ends_with is a pattern character in Legend",
     "The finder escapes them (a `%` is a percent, a backslash is a backslash). Legend's `contains`/`startsWith`/`endsWith` write a LIKE with no escape of its own: on DuckDB `contains('50%')` finds nothing, and on PostgreSQL, where a backslash is the escape of LIKE, it is `contains('\\')` that differs.",
     lambda d: _rows(d, lambda e, g: True) and re.search(r"(contains|starts_with|ends_with)\(\"[^\"]*[%_\\\\]|join\(\"[%_]|constant\(\"[^\"]*[%_]", d["expr"]) is not None),
    ("quote_in_text", "semantics", "A concatenation with a quote in a part",
     "Legend writes the quote with no escape; the rows differ where the name has an apostrophe.", spec(r"a_concatenation_with_a_quote_in_a_part")),
    ("same_numbers_other_digits", "semantics", "The same numbers, written with other digits",
     "An average comes back as `0.50000000000000000000` where the spec has `0.5`: PostgreSQL's numeric keeps its scale. The values are equal.",
     lambda d: _rows(d, _same_numbers)),
    ("date_parts_as_numbers", "semantics", "The hour, minute and second of a datetime come back as decimals, and the second keeps its fraction",
     "`EXTRACT` gives a numeric on PostgreSQL (`23.0`), and the second of `23:59:59.5` is `59.5`, where the finder gives the whole second.",
     expr(r"\.(hour|minute|second|microsecond)\(")),
    ("difference_as_interval", "legend", "A difference of datetimes comes back as a PostgreSQL interval, not a number",
     "`diff_days`, `diff_seconds` and the like give `0 years 0 mons 31 days 0 hours ...` where the spec expects the number of days or seconds.",
     lambda d: " mons " in d["msg"]),
    ("day_of_week_number", "semantics", "The day of the week is numbered from Sunday in Legend; the finder numbers Monday 1 to Sunday 7",
     "The finder numbers the days as ISO does. Legend's `dayOfWeekNumber` follows the database: Sunday is 1 on DuckDB (so Saturday is 7) and 0 on PostgreSQL.",
     expr(r"day_of_week\(\)")),
    ("date_functions", "semantics", "A difference of two dates counts the whole units elapsed in Legend, the boundaries crossed in the finder",
     "`2023-12-31` to `2024-01-01` is one year, one month and one day apart by the boundaries crossed, and no whole unit has elapsed; Legend counts the units elapsed. "
     "The day of the year, the first day of a period and `add_months` are the same family of date arithmetic.",
     lambda d: re.search(r"day_of_week|day_of_year|diff_(years|months|weeks|days|hours|minutes|seconds)|first_day_of|add_months|subtract_months", d["expr"]) is not None),
    ("round_half_even", "semantics", "round() of a half is away from zero in Legend, to the even number in the finder",
     "`round(2.5)` is 3 in Legend and 2 in the finder; `round(0.5)` is 1 and 0.", expr(r"\.round\(")),
    ("mod_of_negatives", "semantics", "mod of a negative number takes the sign of the dividend in Legend; the finder never gives a negative",
     "`-7 mod 3` is -1 in Legend and 2 in the finder (the open decision about `mod`).", expr(r"\.mod\(|%")),
    ("milestoning_infinity", "semantics", "A row with no end date (NULL) is open-ended to the finder and is not matched by Legend",
     "Legend's milestoning wants an infinity date in the end column, as its stereotype says; the finder reads a NULL end as open.",
     lambda d: re.search(_MILESTONED_SUITES, d["spec"]) is not None or "milestoned" in d["spec"] or re.search(r"^(sql_queries|business_range)", d["spec"]) is not None),
]


ROWS_ONLY = {"not_over_missing", "wildcard_in_text", "quote_in_text", "date_functions", "date_parts_as_numbers", "round_half_even", "mod_of_negatives",
             "milestoning_infinity", "same_numbers_other_digits", "missing_comparison", "day_of_week_number"}


def classify(difference: dict):
    for key, kind, title, what, test in RULES:
        if key in ROWS_ONLY and not difference["msg"].startswith("Rows:"):
            continue
        if test(difference):  # type: ignore[operator]
            return key
    return None


def main() -> None:
    backend = sys.argv[1] if len(sys.argv) > 1 else "duckdb"
    differences = load(backend)
    causes: dict[str, list[dict]] = defaultdict(list)
    leftovers = []
    for difference in differences:
        key = classify(difference)
        (causes[key] if key else leftovers).append(difference)
    if leftovers:
        print(f"{len(leftovers)} differences have no cause:")
        for d in leftovers:
            print(" -", d["spec"], "|", d["expr"][:90], "|", d["msg"][:150])
        sys.exit(1)
    by_key = OrderedDict((key, (kind, title, what)) for key, kind, title, what, _ in RULES)
    lines = [f"# The differences on {backend}, by cause", "",
             f"{len(differences)} differences, each in one cause (`tools/categorize_differences.py`, from `DIFFERENCES.{backend}.md`).", ""]
    kinds = OrderedDict()
    for key, (kind, _, _) in by_key.items():
        kinds[kind] = kinds.get(kind, 0) + len(causes.get(key, []))
    lines += ["| kind | differences |", "|---|---|"] + [f"| {k} | {n} |" for k, n in kinds.items()] + [""]
    for key, (kind, title, what) in by_key.items():
        found = causes.get(key, [])
        if not found:
            continue
        lines += [f"## {title} ({len(found)}, {kind})", "", what, ""]
        lines += [f"- `{d['spec']}`" for d in sorted(found, key=lambda d: d["spec"])] + [""]
    out = ROOT / f"DIFFERENCES.{backend}.causes.md"
    out.write_text("\n".join(lines))
    print(f"wrote {out}: {len(differences)} differences in {sum(1 for k in causes)} causes")
    for key, (kind, title, _) in by_key.items():
        if causes.get(key):
            print(f"{len(causes[key]):4}  {kind:11} {title[:100]}")


if __name__ == "__main__":
    main()
