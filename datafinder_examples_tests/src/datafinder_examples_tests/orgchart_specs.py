"""
Test specifications for the simple org chart domain (orgchart_mapping.md).

    hr.employees — id INT, name VARCHAR, manager_id INT, start_date DATE

Data rows (the dates are chosen for the edge cases of date functions: the end of a year, a leap day, a Monday and a Friday):
    id=1 Alice, no manager, start_date=2019-12-31 (a Tuesday, in the first ISO week of 2020)
    id=2 Bob,   manager 1,  start_date=2020-02-29 (a Saturday, a leap day)
    id=3 Carol, manager 1,  start_date=2021-03-01 (a Monday, the day after the end of February)
    id=4 Dave,  manager 2,  start_date=2023-07-14 (a Friday)

    hr.login_events — id INT, employee_id INT, logged_in_at TIMESTAMP, logged_out_at TIMESTAMP (the second is missing for the last login, and later, the same or earlier than the first for the others; the datetimes of the logins are the edge cases of the functions of a datetime)
    id=1 Alice  2024-12-31 23:59:59.500000 (a Tuesday, the 366th day of a leap year, half a second before the new year)
    id=2 Bob    2025-01-01 00:00:00        (a Wednesday, the first day of the year, in the same ISO week as the first login)
    id=3 Carol  2024-03-10 08:55:30.250000 (a Sunday, which is the last day of its ISO week, in a leap year)
    id=4 Alice  2024-02-29 10:00:00        (a leap day, the second login of Alice; Dave has never logged in)

The levels, the salaries and the reviews of the employees are tables of their own, with a processing milestone (in_z, out_z), so that a change is a new row. Each has a row for each
of the employees 1 to 4, in the four cases that make a comparison of one column with another worth checking: the two columns are equal, the first is less, the first is greater, and
the second is missing. The employee 1 also has an earlier row, that was replaced on 2024-01-01 and whose columns are not equal, so that a row of the wrong time is seen:
    hr.levels   — id INT, employee_id INT, level INT, band INT (missing for 4), in_z, out_z
    hr.salaries — id INT, employee_id INT, salary DECIMAL(10,2), budget DECIMAL(10,2) (missing for 4), in_z, out_z
    hr.reviews  — id INT, employee_id INT, due_date DATE, reviewed_on DATE (missing for 4), rating DOUBLE, target_rating DOUBLE (missing for 4), approved BOOLEAN (missing for 4), in_z, out_z
"""
import datetime
import decimal

from datafinder import DayOfWeek, constant, first_day_of_this_month, first_day_of_this_quarter, first_day_of_this_year, now, previous_day_of_week, today, when
from datafinder.expressions import count_all
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

ORGCHART_MAPPING = "orgchart_mapping.md"
ORGCHART_KEYLESS_MAPPING = "orgchart_keyless_mapping.md"

def _every_comparison(a, b):
    """The six comparisons of a column with another as columns of the result: for the two columns of a pair, the rows are equal, less, greater and the second missing."""
    return [(a < b).alias("lt"), (a <= b).alias("lte"), (a > b).alias("gt"), (a >= b).alias("gte"), a.eq(b).alias("eq"), a.ne(b).alias("ne")]


ORGCHART_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="all_employees",
            query=lambda f: f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="manager_name_for_bob",
            query=lambda f: f.find_all([f.name(), f.manager().name()], f.name().eq("Bob")),
        ),
        TestExpectation(
            name="a_step_keeps_the_name_a_column_was_given",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).distinct()
                 .extend(size=lambda r: r.employeeName.length())
                 .filter(lambda r: r.size > 4)
                 .select("employeeName", "size")),
        ),
        TestExpectation(
            name="a_step_is_ordered_by_a_column_of_the_result_before_it",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].descending()))(
                f.find_all([f.name().alias("employeeName")]).limit(3).filter(lambda r: r.employeeName != "Bob")),
        ),
        TestExpectation(
            name="the_manager_of_a_manager",
            query=lambda f: f.find_all([f.name(), f.manager().manager().name()], f.name().eq("Dave")),
        ),
        TestExpectation(
            name="a_result_is_ordered_by_a_column_that_is_a_constant",
            query=lambda f: (lambda r: r.order_by(r["greeting"].ascending(), r["name"].descending()))(
                f.find_all([f.name().alias("name"), constant("Hello").alias("greeting")])),
        ),
        TestExpectation(
            name="a_result_is_ordered_by_a_column_of_the_result_it_was_made_from",
            query=lambda f: (lambda r: r.distinct().order_by(r["employeeName"].descending()))(
                f.find_all([f.name().alias("employeeName")])),
        ),
        # --- a step over a result is part of the select the result is, as far as it can be ---
        TestExpectation(
            name="a_filter_of_a_result_is_in_its_select",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).filter(lambda r: r.employeeName != "Bob")),
        ),
        TestExpectation(
            name="an_extend_and_a_filter_on_the_column_it_made_are_in_one_select",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")])
                 .extend(size=lambda r: r.employeeName.length())
                 .filter(lambda r: r.size > 4, lambda r: r.employeeName != "Alice")),
        ),
        TestExpectation(
            name="a_filter_of_a_filter_is_one_where",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).filter(lambda r: r.employeeName != "Bob").filter(lambda r: r.employeeName != "Dave")),
        ),
        TestExpectation(
            name="a_select_of_the_columns_of_a_result_is_in_its_select",
            query=lambda f: (lambda r: r.order_by(r["size"].ascending(), r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .extend(size=lambda r: r.employeeName.length())
                 .select("size", "employeeName")),
        ),
        TestExpectation(
            name="a_column_renamed_by_extend_and_select_is_in_one_select",
            query=lambda f: (lambda r: r.order_by(r["First Name"].ascending()))(
                f.find_all([f.name().alias("firstName")])
                 .extend(**{"First Name": lambda r: r.firstName})
                 .select("First Name")),
        ),
        TestExpectation(
            name="an_aggregate_of_a_filtered_result_is_in_one_select",
            query=lambda f: (lambda r: r.order_by(r["small"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .filter(lambda r: r.employeeName != "Dave")
                 .extend(small=lambda r: r.id < 3)
                 .group_by(lambda r: r.small)
                 .aggregate(total=lambda r: r.id.sum())),
        ),
        TestExpectation(
            name="an_aggregate_of_the_whole_result_is_in_one_select",
            query=lambda f: f.find_all([f.id_().alias("id")]).filter(lambda r: r.id > 1).aggregate(total=lambda r: r.id.sum(), n=lambda r: r.id.count()),
        ),
        TestExpectation(
            name="a_filter_on_an_aggregate_is_over_the_select_that_made_it",
            query=lambda f: f.find_all([f.id_().alias("id")]).aggregate(total=lambda r: r.id.sum()).filter(lambda r: r.total > 5),
        ),
        TestExpectation(
            name="distinct_after_an_order_is_in_the_select_that_orders",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].descending()).distinct())(
                f.find_all([f.name().alias("employeeName")])),
        ),
        TestExpectation(
            name="a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select",
            query=lambda f: (lambda r: r.order_by(r["id"].ascending()))(
                f.find_all([f.id_().alias("id"), (f.id_() > 2).alias("big")]).extend(listed=lambda r: r.big.is_in([True]))),
        ),
        TestExpectation(
            name="a_filter_on_a_window_column_is_still_over_the_select_that_made_it",
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .extend(newest=lambda r: r.id.max().over())
                 .filter(lambda r: r.id == r.newest)),
        ),
        TestExpectation(
            name="fill_null_replaces_a_missing_manager",
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().fill_null("nobody")]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # Alice has no manager: a missing id is not over 1, so she is left out; Dave's manager is 2
            name="an_ordering_of_an_optional_navigation_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.name()], f.manager().id_() > 1).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # Alice has no manager: a missing id is not over 1, and the NOT of an ordering over a missing value is not true either, so she is left out
            name="not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.name()], ~(f.manager().id_() > 1)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="concat_with_a_missing_part_is_missing",
            query=lambda f: f.find_all(
                [f.name() + " reports to " + f.manager().name()]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="filter_on_a_function_of_a_related_column",
            query=lambda f: f.find_all(
                [f.name()], f.manager().name().upper().eq("ALICE")
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the name of the employee and the name of the manager are two sorts, though both are a column called name: the later is primary
            # (Alice has no manager, which sorts first; then Alice's reports by name descending, then Bob's)
            name="chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts",
            query=lambda f: f.find_all([f.name()]).order_by(f.name().descending()).order_by(f.manager().name().ascending()),
        ),
        TestExpectation(
            name="a_condition_on_a_related_column_as_a_column",
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().is_none()]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_comparison_with_a_missing_value_is_false",
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().eq("Alice")]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="alias_names_a_column_reached_through_an_association",
            query=lambda f: f.find_all(
                [f.name().alias("Employee"), f.manager().name().alias("Boss")], f.name().eq("Bob")
            ),
        ),
        TestExpectation(
            name="fill_null_leaves_a_value_that_is_there",
            query=lambda f: f.find_all(
                [f.name().fill_null("nobody")], f.name().eq("Bob")
            ),
        ),
        TestExpectation(
            name="if_on_a_related_column_with_a_fallback",
            query=lambda f: f.find_all(
                [f.name(), when(f.manager().name().is_none()).then("top").otherwise(f.manager().name())]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="if_whose_condition_is_missing_takes_otherwise",
            query=lambda f: f.find_all(
                [f.name(), when(f.manager().name().eq("Alice")).then("alice").otherwise("other")]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out",
            query=lambda f: f.find_all(
                [f.name()], when(f.manager().name().eq("Alice")).then(True).otherwise(False)
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise",
            query=lambda f: f.find_all(
                [f.name()], when(f.manager().name().eq("Alice")).then(False).otherwise(True)
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="manager_name_for_dave",
            query=lambda f: f.find_all([f.name(), f.manager().name()], f.name().eq("Dave")),
        ),
        TestExpectation(
            name="filter_by_manager_alice",
            query=lambda f: f.find_all(
                [f.name()], f.manager().name().eq("Alice")
            ).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="filter_by_manager_bob",
            query=lambda f: f.find_all([f.name()], f.manager().name().eq("Bob")),
        ),
        # --- Maths of an Integer column: the ids are 1 to 4 ---
        TestExpectation(
            name="trigonometric_functions_of_an_integer",
            query=lambda f: f.find_all([f.id_(), f.id_().sin().alias("sin"), f.id_().cos().alias("cos"), f.id_().tan().alias("tan"),
                                        f.id_().atan().alias("atan"), f.id_().atan2(2).alias("atan2")]).order_by(f.id_().ascending()),
            approximate=True,
        ),
        TestExpectation(
            # asin and acos are of 0 and 1 only: id mod 2 is 1, 0, 1, 0
            name="asin_and_acos_of_an_integer_modulo_two",
            query=lambda f: f.find_all([f.id_(), f.id_().mod(2).alias("odd"), f.id_().mod(2).asin().alias("asin"), f.id_().mod(2).acos().alias("acos")])
                             .order_by(f.id_().ascending()),
            approximate=True,
        ),
        TestExpectation(
            name="ceil_and_floor_of_an_integer_are_the_integer",
            query=lambda f: f.find_all([f.id_(), f.id_().ceil().alias("ceil"), f.id_().floor().alias("floor")]).order_by(f.id_().ascending()),
        ),
        # A negative integer is a constant (the result of integer arithmetic has no functions of its own)
        TestExpectation(
            name="abs_of_a_negative_integer_zero_and_a_positive_integer",
            query=lambda f: f.find_all([constant(-2).abs().alias("negative"), constant(0).abs().alias("zero"), constant(2).abs().alias("positive")], f.id_().eq(1)),
        ),
        TestExpectation(
            # the modulo is never negative, as in mathematics (as Legend's mod is), whatever the sign of either number
            name="mod_of_integers_of_each_sign_is_never_negative",
            query=lambda f: f.find_all([constant(7).mod(3).alias("both_positive"), constant(-7).mod(3).alias("negative_dividend"),
                                        constant(7).mod(-3).alias("negative_divisor"), constant(-7).mod(-3).alias("both_negative")], f.id_().eq(1)),
        ),
        TestExpectation(
            name="power_of_a_negative_integer_is_negative_to_an_odd_power",
            query=lambda f: f.find_all([constant(-3).power(2).alias("squared"), constant(-3).power(3).alias("cubed"), constant(-3).power(0).alias("zeroth")],
                                       f.id_().eq(1)),
        ),
        TestExpectation(
            name="sqrt_exp_and_log_of_an_integer",
            query=lambda f: f.find_all([f.id_(), f.id_().sqrt().alias("root"), f.id_().exp().alias("exp"), f.id_().log().alias("log")]).order_by(f.id_().ascending()),
            approximate=True,
        ),
        TestExpectation(
            # a tie of the tens (5 and 15, and -5 and -15) is rounded to the even ten (0, 20, 0 and -20)
            name="round_of_an_integer_to_the_tens",
            query=lambda f: f.find_all([constant(5).round(-1).alias("five"), constant(15).round(-1).alias("fifteen"), constant(14).round(-1).alias("fourteen"),
                                        constant(-5).round(-1).alias("minus_five"), constant(-15).round(-1).alias("minus_fifteen")], f.id_().eq(1)),
        ),
        TestExpectation(
            # a division of integers is a double, 7 / 2 is 3.5: the library types it so, as it does a division in Python
            name="division_of_an_integer_is_a_double",
            query=lambda f: f.find_all([f.id_(), (f.id_() / 2).alias("half"), (7 / f.id_()).alias("seven_over")]).order_by(f.id_().ascending()),
            approximate=True,
        ),
        TestExpectation(
            # Alice has no manager: what is read of a missing integer is missing, and fill_null gives it a value
            name="an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing",
            query=lambda f: f.find_all([f.name(), f.manager().id_().alias("manager"), f.manager().id_().fill_null(0).alias("filled"),
                                        (f.manager().id_() + 1).alias("next"), f.manager().id_().abs().alias("abs")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="average_deviation_and_variance_of_the_integer_ids",
            query=lambda f: f.find_all([f.id_().average().alias("average"), f.id_().std().alias("std"), f.id_().var().alias("var"),
                                        f.id_().std(ddof=0).alias("std_population"), f.id_().var(ddof=0).alias("var_population")]),
            approximate=True,
        ),
        TestExpectation(
            # the median of 1, 2, 3 and 4 is 2.5, or 2 as the one nearest to it that is there
            name="quantiles_of_the_integer_ids",
            query=lambda f: f.find_all([f.id_().quantile(0.5).alias("median"), f.id_().quantile(0.25).alias("lower_quartile"),
                                        f.id_().percentile(0.9).alias("p90"), f.id_().quantile(0.5, method="inverted_cdf").alias("nearest_median")]),
            approximate=True,
        ),
    ],
)


# --- shift: the value of the row before or after, of a date (with a date to fill where there is no row) and of a column read through a navigation ---
ORGCHART_SHIFT_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        # a column the query gives no name is named by what is done and to which column; the names are not written in the query
        TestExpectation(
            name="columns_without_an_alias_are_named_by_what_is_done_to_which_column",
            query=lambda f: f.find_all([f.id_(), f.start_date().year(), f.start_date().add_days(1), f.start_date().diff_days(datetime.date(2020, 1, 1)),
                                        f.name().upper(), f.id_().rank(), f.start_date().shift(1, fill_value=datetime.date(2000, 1, 1))])
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="shift_of_a_date_fills_with_a_date_where_there_is_no_row",
            query=lambda f: f.find_all([f.id_(), f.start_date().shift(1, fill_value=datetime.date(2000, 1, 1)).alias("before"),
                                        f.start_date().shift(-1, fill_value=datetime.date(2099, 12, 31)).alias("after")]).order_by(f.id_().ascending()),
        ),
        # the managers are none, Alice, Alice and Bob: the employee 2 follows Alice, who has no manager (a missing value that is a row's own), and the fill is for the first row only
        TestExpectation(
            name="shift_of_a_column_read_through_a_navigation",
            query=lambda f: f.find_all([f.id_(), f.manager().name().shift(1, fill_value="-", order_by=[f.id_().ascending()]).alias("manager_of_the_row_before")])
            .order_by(f.id_().ascending()),
        ),
    ],
)


# The employees table has no primary key in this mapping, so there is no key to group an aggregate of the reports by: the query is grouped by the plain columns it
# selects and by nothing else (the names are all different, so each employee is still a group of their own).
ORGCHART_KEYLESS_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_KEYLESS_MAPPING,
    expectations=[
        TestExpectation(
            name="an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns",
            query=lambda f: f.find_all(
                [f.name(), f.employees().id_().count().alias("reports")]
            ).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee",
            query=lambda f: f.find_all([f.employees().id_().count().alias("reports")]),
        ),
        # an aggregate of an aggregate is worked out for each row of the table, which it tells apart by a key of one column: this table has none
        TestExpectation(
            name="an_aggregate_of_an_aggregate_of_a_table_with_no_key_is_refused",
            query=lambda f: f.find_all([f.employees().id_().sum().sum()]),
        ),
    ],
)


# An aggregate over a to-many association is computed for each row of the root table, so each employee gets the
# aggregate of their own reports; employees with no reports get a count of 0.
ORGCHART_AGGREGATE_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        # --- The earliest or latest date of a group compared with a date written as text ---
        TestExpectation(name="the_earliest_date_of_each_manager_is_after_a_date_written_as_text",
                        query=lambda f: f.find_all([f.manager().name(), f.start_date().min().alias("first")]).group_by(f.manager().name())
                        .having(f.start_date().min() > "2020-01-01").order_by(f.manager().name().ascending())),
        TestExpectation(name="the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text",
                        query=lambda f: f.find_all([f.manager().name(), f.start_date().max().alias("last")]).group_by(f.manager().name())
                        .having(f.start_date().max() <= "2021-03-01").order_by(f.manager().name().ascending())),
        TestExpectation(
            name="count_of_reports_for_each_employee",
            query=lambda f: f.find_all(
                [f.name(), f.employees().id_().count()]
            ).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="count_of_reports_alone_is_still_for_each_employee",
            query=lambda f: f.find_all(
                [f.employees().id_().count()]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="explicit_group_by_is_used_as_given",
            # the employee with no manager is first: a missing value is the smallest, so it comes first when ascending
            query=lambda f: f.find_all(
                [f.manager().name(), f.id_().count()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        TestExpectation(
            name="aggregate_over_a_to_one_association_groups_by_the_plain_columns",
            # the employee with no manager is first: a missing value is the smallest, so it comes first when ascending
            query=lambda f: f.find_all(
                [f.manager().name(), f.id_().count()]
            ).order_by(f.manager().name().ascending()),
        ),
        # --- the columns that are not aggregates are what the aggregates are grouped by, and the query is grouped by nothing else ---
        # an expression of a column is a grouping of its own: the group of an upper case manager name has the reports of Alice (Bob 2 and Carol 3, 2.5 on average)
        TestExpectation(
            name="an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression",
            query=lambda f: f.find_all(
                [f.manager().name().upper().alias("manager"), f.id_().average().alias("average_id")]
            ).order_by(f.manager().name().upper().ascending()),
        ),
        # a constant is a column of the select and not of the grouping (a number in a GROUP BY is the position of a column)
        TestExpectation(
            name="a_constant_beside_an_aggregate_is_not_grouped",
            query=lambda f: f.find_all(
                [f.manager().name(), constant(7).alias("seven"), f.id_().count().alias("employees")]
            ).order_by(f.manager().name().ascending()),
        ),
        # a window function is not a grouping: it is worked out over the groups, here the rank of the sum of the ids of each manager's employees
        TestExpectation(
            name="a_window_function_beside_an_aggregate_is_not_grouped",
            query=lambda f: f.find_all(
                [f.manager().name(), f.id_().sum().alias("sum_of_ids"), f.id_().rank(order_by=[f.id_().sum().descending()]).alias("rank_of_sum")]
            ).order_by(f.manager().name().ascending()),
        ),
        # the key of the root is selected itself beside an aggregate of the reports, which are for each employee: grouped by it once, and not twice
        TestExpectation(
            name="the_key_of_the_root_beside_an_aggregate_of_the_reports_is_grouped_once",
            query=lambda f: f.find_all(
                [f.id_(), f.employees().id_().count().alias("reports")]
            ).order_by(f.id_().ascending()),
        ),
        # an aggregate over a to-one step is not for each employee: with a plain column it is grouped by that and not by the key of the root, and
        # alone it has no grouping and is one row (the three employees that have a manager)
        TestExpectation(
            name="an_aggregate_over_a_to_one_step_beside_a_plain_column_is_not_grouped_by_the_key",
            query=lambda f: f.find_all(
                [f.name(), f.manager().id_().count().alias("managers")]
            ).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="an_aggregate_over_a_to_one_step_alone_is_one_row",
            query=lambda f: f.find_all([f.manager().id_().count().alias("with_a_manager")]),
        ),
        # An aggregate of an aggregate: the inner one is worked out for each employee, over their own reports, and the outer one over the groups
        # of the query. Alice's reports are Bob (2) and Carol (3), and Bob's is Dave (4): the employee ids each has are summed, 5 and 4, and
        # Carol and Dave have no reports, so their sum is missing and no group counts it.
        TestExpectation(
            name="sum_of_the_sums_of_the_reports_ids_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().sum()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            # Alice has no manager: her 5 is the first group's. Alice's group is Bob's 4 and Carol's missing sum, and Bob's is Dave's missing sum.
        ),
        TestExpectation(
            name="average_of_the_counts_of_the_reports_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().count().average()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            # the counts are Alice 2, Bob 1, Carol 0 and Dave 0: Alice's group is 2, Alice's reports' (Bob and Carol) is (1 + 0) / 2, Bob's reports' is 0
        ),
        TestExpectation(
            name="aggregate_of_an_aggregate_alone_covers_every_employee",
            query=lambda f: f.find_all([f.employees().id_().sum().sum()]),
        ),
        # the inner aggregate reads an expression and not a column: the sums of twice the reports' ids are 10 (Alice) and 8 (Bob)
        TestExpectation(
            name="aggregate_of_an_aggregate_of_an_expression_covers_every_employee",
            query=lambda f: f.find_all([(f.employees().id_() * 2).sum().sum().alias("total")]),
        ),
        # A percentile of an aggregate: the sums of the reports' ids are 5 (Alice) and 4 (Bob), and Carol's and Dave's are missing, so the
        # percentile is of 4 and 5: the 25th is 4.25 between them, and the discrete 75th is the 5 that is there.
        TestExpectation(
            name="percentiles_of_the_sums_of_the_reports_ids",
            query=lambda f: f.find_all([
                f.employees().id_().sum().percentile(0.25).alias("p25"),
                f.employees().id_().sum().percentile(0.75, continuous=False).alias("p75_discrete"),
            ]),
        ),
        # By manager the groups hold one sum each, or none: the group with no manager has Alice's 5, Alice's has Bob's 4 (Carol's is missing)
        # and Bob's has none, so its percentile is missing.
        TestExpectation(
            name="percentile_of_the_sums_of_the_reports_ids_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().percentile(0.5)]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        TestExpectation(
            name="join_of_the_joined_names_of_the_reports",
            # Only the employees with reports are read: the join of no names is NULL in most engines and the empty text in Spark. Alice's reports are
            # joined, in the order of their names, to "Bob*Carol" and Bob's to "Dave", and each is in the group of their manager.
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().name().join("*", order_by=[f.employees().name().ascending()]).join("-")],
                f.employees().exists(),
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        # The same reports are read two ways in one query: each report is a row (the count), and each employee's reports are summed first
        # (the maximum of those).
        TestExpectation(
            name="an_aggregate_of_the_reports_beside_an_aggregate_of_an_aggregate_of_them",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().count(), f.employees().id_().sum().max()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        # A window that is ordered by an aggregate of an aggregate: the groups are ordered by the largest of the sums of their reports' ids, and
        # the running total of those largest sums is taken in that order. The largest sums are Bob's group (Dave has no reports) none, Alice's
        # group 4 (Bob's reports sum to 4, Carol has none) and the group with no manager 5 (Alice's). A missing value is first when ascending,
        # so the running totals are none, 4 and 4 + 5 = 9.
        TestExpectation(
            name="running_total_of_the_largest_sums_of_the_reports_ids_in_their_order",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().max().sum().over(order_by=[f.employees().id_().sum().max().ascending()]).alias("running")]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        # A window that is partitioned by an aggregate of an aggregate: the groups that have the same smallest count of their reports' reports
        # are one partition, and the largest sums are totalled in each. The counts of reports are Alice 2, Bob 1, Carol 0 and Dave 0, so the
        # smallest in the group with no manager (Alice) is 2, in Alice's group (Bob and Carol) 0, and in Bob's group (Dave) 0. Alice's group and
        # Bob's are one partition: their largest sums, 4 and none, total 4, which each has. The group with no manager is a partition of its own, 5.
        TestExpectation(
            name="total_of_the_largest_sums_of_the_reports_ids_by_the_smallest_count_of_the_reports",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().max().sum().over(partition_by=[f.employees().id_().count().min()]).alias("total")]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
        # An aggregate of a to-many step as a condition is asked of the employee's own reports, as a correlated subquery: no join repeats the
        # employee and nothing is grouped. Alice's reports (Bob 2 and Carol 3) sum to 5, Bob's (Dave 4) to 4, and Carol and Dave have none.
        TestExpectation(
            name="filter_by_the_sum_of_the_reports_ids",
            query=lambda f: f.find_all([f.name()], f.employees().id_().sum() > 4).order_by(f.name().ascending()),
        ),
        # No reports is no sum, not a sum of 0: Carol and Dave are not below 100, so only Alice and Bob are.
        TestExpectation(
            name="filter_by_the_sum_of_the_reports_ids_below_a_bound_leaves_out_who_has_none",
            query=lambda f: f.find_all([f.name()], f.employees().id_().sum() < 100).order_by(f.name().ascending()),
        ),
        # The aggregate against a value of the employee: Alice's 2 * 1 <= 5 and Bob's 2 * 2 <= 4 (the bound is met), Carol's and Dave's are missing.
        TestExpectation(
            name="filter_by_the_sum_of_the_reports_ids_against_the_employees_own_id",
            query=lambda f: f.find_all([f.name()], (f.id_() * 2) <= f.employees().id_().sum() * 1).order_by(f.name().ascending()),
        ),
        # An aggregate through two to-many steps joins the second inside the subquery: Alice's reports' reports are Dave (4), and no one else's
        # reports have reports.
        TestExpectation(
            name="filter_by_the_sum_of_the_reports_reports_ids",
            query=lambda f: f.find_all([f.name()], f.employees().employees().id_().sum() > 3).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="filter_by_the_count_of_the_reports_with_another_condition",
            query=lambda f: f.find_all([f.name()], (f.employees().id_().count() >= 1).and_(f.name().ne("Alice"))).order_by(f.name().ascending()),
        ),
    ],
)


# exists() and not_exists() on a to-many association ask whether a row exists, so a manager with several reports is
# one row, and counts once. Alice has two reports (Bob and Carol), Bob has one (Dave); Carol and Dave have none. The
# reports are rows of the same table, so the sub-select has an alias of its own.
ORGCHART_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            # exists and not_exists are conditions like the others: they combine with | and &. Alice has no manager
            name="not_exists_or_a_comparison",
            query=lambda f: f.find_all([f.name()], f.manager().not_exists() | (f.id_() == 4)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # (a manager or the id 1) and an id under 4: the brackets are what keep the id 4 out
            name="exists_or_a_comparison_under_an_and",
            query=lambda f: f.find_all([f.name()], (f.manager().exists() | (f.id_() == 1)) & (f.id_() < 4)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a to-one association: Alice has no manager (her manager_id is missing), so she is the one with none
            name="exists_to_one_is_a_row_with_a_manager",
            query=lambda f: f.find_all([f.name()], f.manager().exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_exists_to_one_includes_a_missing_key",
            query=lambda f: f.find_all([f.name()], f.manager().not_exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="exists_to_many_is_one_row_however_many_rows_match",
            query=lambda f: f.find_all([f.name()], f.employees().exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="exists_to_many_counts_a_row_once",
            query=lambda f: f.find_all([count_all()], f.employees().exists()),
        ),
        TestExpectation(
            name="not_exists_to_many_is_a_row_with_no_match",
            query=lambda f: f.find_all([f.name()], f.employees().not_exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="exists_and_not_exists_on_one_step_cover_every_row_once",
            query=lambda f: f.find_all(
                [f.name()], f.employees().exists().or_(f.employees().not_exists())
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="exists_to_many_through_a_to_one_step_is_one_row",
            # Bob, Carol and Dave each have a manager with reports. Alice has two, so a join would repeat Bob and Carol.
            query=lambda f: f.find_all([f.name()], f.manager().employees().exists())
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="reading_a_value_through_the_step_keeps_a_row_for_each_match",
            # A value read through the step is a row for each report, and exists() then holds for a report in the result
            query=lambda f: f.find_all([f.name(), f.employees().name()], f.employees().exists())
            .order_by(f.id_().ascending(), f.employees().name().ascending()),
        ),
    ],
)


_D2 = datetime.date(2020, 2, 29)
_D3 = datetime.date(2021, 3, 1)
_WEEK = [datetime.date(2024, 3, 4) + datetime.timedelta(days=n) for n in range(7)]  # Monday to Sunday

ORGCHART_DATE_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="a_date_is_in_a_list_of_dates",
            # Alice's end of a year and Bob's leap day
            query=lambda f: f.find_all([f.name()], f.start_date().is_in([datetime.date(2019, 12, 31), datetime.date(2020, 2, 29)])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_date_is_not_in_a_list_of_dates",
            query=lambda f: f.find_all([f.name()], f.start_date().is_not_in([datetime.date(2019, 12, 31), datetime.date(2020, 2, 29)])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="an_integer_is_not_in_a_list_of_integers",
            query=lambda f: f.find_all([f.name()], f.id_().is_not_in([1, 2])).order_by(f.id_().ascending()),
        ),
        # --- Date extract ---
        TestExpectation(name="year_extract", query=lambda f: f.find_all([f.start_date().year()], f.id_().eq(2))),
        TestExpectation(name="a_date_part_is_in_a_list", query=lambda f: f.find_all([f.id_()], f.start_date().year().is_in([2019, 2021])).order_by(f.id_().ascending())),
        TestExpectation(name="month_extract", query=lambda f: f.find_all([f.start_date().month()], f.id_().eq(2))),
        TestExpectation(name="day_extract", query=lambda f: f.find_all([f.start_date().day()], f.id_().eq(2))),
        TestExpectation(name="quarter_extract", query=lambda f: f.find_all([f.start_date().quarter()], f.id_().eq(4))),
        # the last day of 2019 is in the first week of 2020 by ISO 8601
        TestExpectation(name="week_extract", query=lambda f: f.find_all([f.start_date().week_of_year()], f.id_().eq(1))),
        # --- A condition is a boolean column of a result ---
        TestExpectation(
            name="a_condition_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list",
            query=lambda f: (lambda r: r.order_by(r["id"].ascending()))(
                f.find_all([f.id_().alias("id"), (f.start_date() > datetime.date(2020, 12, 31)).alias("late")])
                 .extend(listed=lambda r: r.late.is_in([True, False]), only_true=lambda r: r.late.is_in([True]))),
        ),
        # --- Day of the year, the name of the day, and a datetime as a date ---
        TestExpectation(
            name="day_of_year_extract",
            # 31 + 29: 2020 is a leap year and the 29th of February is its 60th day
            query=lambda f: f.find_all([f.start_date().day_of_year()], f.id_().eq(2)),
        ),
        TestExpectation(name="day_of_week_name", query=lambda f: f.find_all([f.start_date().day_of_week_name()], f.id_().eq(2))),
        TestExpectation(name="a_filter_on_the_name_of_the_day", query=lambda f: f.find_all([f.id_()], f.start_date().day_of_week_name().eq("Saturday"))),
        TestExpectation(
            name="the_date_of_a_datetime",
            query=lambda f: f.find_all([constant(datetime.datetime(2024, 3, 15, 13, 45, 10)).date()], f.id_().eq(1)),
        ),
        # every day of the week, from constants: the name of the day is spelled out in SQL, so each of the seven is checked
        TestExpectation(
            name="the_number_of_each_day_of_the_week_is_the_iso_number",
            # Monday is 1 and Sunday is 7
            query=lambda f: f.find_all([constant(day).day_of_week().alias(str(day)) for day in _WEEK], f.id_().eq(1)),
        ),
        TestExpectation(
            name="the_name_of_each_day_of_the_week",
            query=lambda f: f.find_all([constant(day).day_of_week_name().alias(str(day)) for day in _WEEK], f.id_().eq(1)),
        ),
        # --- Weeks and microseconds ---
        TestExpectation(
            name="add_weeks",
            # a week is 7 days: ANSI has no week unit
            query=lambda f: f.find_all([f.start_date().add_weeks(1)], f.id_().eq(2)),
        ),
        TestExpectation(name="subtract_weeks", query=lambda f: f.find_all([f.start_date().subtract_weeks(2)], f.id_().eq(1))),
        TestExpectation(
            name="add_microseconds_to_a_datetime",
            # a microsecond is a millionth of a second: ANSI has no microsecond unit (the SQL has INTERVAL '0.123456' SECOND)
            query=lambda f: f.find_all([constant(datetime.datetime(2014, 12, 4, 15, 22, 23)).add_microseconds(123456)], f.id_().eq(1)),
        ),
        TestExpectation(
            name="a_timedelta_with_microseconds_is_added_to_a_datetime",
            query=lambda f: f.find_all([constant(datetime.datetime(2014, 12, 4, 15, 22, 23)) + datetime.timedelta(seconds=1, microseconds=500000)],
                                       f.id_().eq(1)),
        ),
        TestExpectation(
            name="a_filter_on_a_date_a_day_later",
            query=lambda f: f.find_all([f.id_()], f.start_date().eq(constant(datetime.date(2020, 2, 28)).add_days(1))),
        ),
        # --- The most recent and the previous day of the week ---
        TestExpectation(
            name="most_recent_monday",
            query=lambda f: f.find_all([f.start_date().most_recent_day_of_week(DayOfWeek.MONDAY)], f.id_().eq(2)),
        ),
        TestExpectation(
            name="the_most_recent_friday_of_a_friday_is_that_day",
            query=lambda f: f.find_all([f.start_date().most_recent_day_of_week(DayOfWeek.FRIDAY)], f.id_().eq(4)),
        ),
        TestExpectation(
            name="the_previous_friday_of_a_friday_is_a_week_before",
            query=lambda f: f.find_all([f.start_date().previous_day_of_week(DayOfWeek.FRIDAY)], f.id_().eq(4)),
        ),
        TestExpectation(
            name="the_previous_sunday",
            query=lambda f: f.find_all([f.start_date().previous_day_of_week(DayOfWeek.SUNDAY)], f.id_().eq(2)),
        ),
        # --- Relative to now: today(), now() and the first day of this period ---
        # --- A date column compared with a date written as text, which is ISO: YYYY-MM-DD ---
        TestExpectation(name="a_date_column_equals_a_date_written_as_text", query=lambda f: f.find_all([f.id_()], f.start_date().eq("2020-02-29"))),
        TestExpectation(name="a_date_column_is_not_equal_to_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().ne("2020-02-29")).order_by(f.id_().ascending())),
        TestExpectation(name="a_date_column_is_after_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date() > "2020-02-29").order_by(f.id_().ascending())),
        TestExpectation(name="a_date_column_is_at_or_before_the_last_day_of_a_year_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date() <= "2019-12-31")),
        TestExpectation(name="a_date_column_is_in_dates_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().is_in(["2019-12-31", "2023-07-14"])).order_by(f.id_().ascending())),
        TestExpectation(name="a_date_column_is_not_in_dates_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().is_not_in(["2019-12-31", "2023-07-14"])).order_by(f.id_().ascending())),
        # --- A date moved or cut, compared with a date written as text ---
        TestExpectation(name="a_date_plus_a_day_equals_a_date_written_as_text", query=lambda f: f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-01-01"))),
        TestExpectation(name="a_leap_day_plus_a_day_equals_the_first_of_march_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-03-01"))),
        TestExpectation(name="a_leap_day_plus_a_month_equals_a_date_written_as_text", query=lambda f: f.find_all([f.id_()], f.start_date().add_months(1).eq("2020-03-29"))),
        TestExpectation(name="the_first_day_of_the_month_equals_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().first_day_of_month().eq("2021-03-01"))),
        TestExpectation(name="a_date_minus_a_day_is_after_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().subtract_days(1) > "2021-02-28").order_by(f.id_().ascending())),
        TestExpectation(name="a_date_plus_a_day_is_in_dates_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().add_days(1).is_in(["2020-01-01", "2023-07-15"])).order_by(f.id_().ascending())),
        TestExpectation(name="rows_before_today", query=lambda f: f.find_all([f.id_()], f.start_date() < today()).order_by(f.id_().ascending())),
        TestExpectation(name="no_row_is_today", query=lambda f: f.find_all([f.id_()], f.start_date().eq(today()))),
        TestExpectation(name="rows_before_now", query=lambda f: f.find_all([f.id_()], f.start_date() < now()).order_by(f.id_().ascending())),
        TestExpectation(
            name="rows_before_the_first_day_of_this_month_quarter_and_year",
            query=lambda f: f.find_all([f.id_()], (f.start_date() < first_day_of_this_month())
                                       .and_(f.start_date() < first_day_of_this_quarter())
                                       .and_(f.start_date() < first_day_of_this_year())).order_by(f.id_().ascending()),
        ),
        TestExpectation(name="rows_after_the_previous_monday", query=lambda f: f.find_all([f.id_()], f.start_date() > previous_day_of_week(DayOfWeek.MONDAY))),
        # --- First day of the week, month, quarter or year ---
        TestExpectation(name="first_day_of_week", query=lambda f: f.find_all([f.start_date().first_day_of_week()], f.id_().eq(1))),
        TestExpectation(name="first_day_of_month", query=lambda f: f.find_all([f.start_date().first_day_of_month()], f.id_().eq(2))),
        TestExpectation(name="first_day_of_quarter", query=lambda f: f.find_all([f.start_date().first_day_of_quarter()], f.id_().eq(3))),
        TestExpectation(name="first_day_of_year", query=lambda f: f.find_all([f.start_date().first_day_of_year()], f.id_().eq(4))),
        TestExpectation(
            name="filter_on_first_day_of_month",
            query=lambda f: f.find_all([f.id_()], f.start_date().first_day_of_month() == datetime.date(2020, 2, 1)),
        ),
        # --- Earliest and latest date ---
        TestExpectation(name="earliest_and_latest_date", query=lambda f: f.find_all([f.start_date().min(), f.start_date().max()])),
        # --- Date arithmetic: the 29th of February is the day that has no same day in the year after or before ---
        TestExpectation(name="subtract_months_one", query=lambda f: f.find_all([f.start_date().subtract_months(1)], f.id_().eq(2))),
        TestExpectation(name="add_days_ten", query=lambda f: f.find_all([f.start_date().add_days(10)], f.id_().eq(1))),
        TestExpectation(name="subtract_days_five", query=lambda f: f.find_all([f.start_date().subtract_days(5)], f.id_().eq(3))),
        TestExpectation(name="add_months_one", query=lambda f: f.find_all([f.start_date().add_months(1)], f.id_().eq(1))),
        TestExpectation(name="add_years_one", query=lambda f: f.find_all([f.start_date().add_years(1)], f.id_().eq(2))),
        # a month that is short takes the last day of it: 31 December plus two months is 29 February
        TestExpectation(name="add_months_takes_the_last_day_of_a_short_month", query=lambda f: f.find_all([f.start_date().add_months(2)], f.id_().eq(1))),
        # but the last day of a month is not carried to the last day of the month it reaches: the 30th of April plus a month is the 30th of May,
        # and the 28th of February 2019 plus a year is the 28th of February 2020 (not the 29th, the last day of it)
        TestExpectation(
            name="add_months_to_the_last_day_of_a_month_keeps_the_day",
            query=lambda f: f.find_all([constant(datetime.date(2021, 4, 30)).add_months(1)], f.id_().eq(1)),
        ),
        TestExpectation(
            name="add_years_to_the_last_day_of_february_keeps_the_day",
            query=lambda f: f.find_all([constant(datetime.date(2019, 2, 28)).add_years(1)], f.id_().eq(1)),
        ),
        TestExpectation(
            name="subtract_months_takes_the_last_day_of_a_short_month",
            query=lambda f: f.find_all([constant(datetime.date(2020, 3, 31)).subtract_months(1)], f.id_().eq(1)),
        ),
        # --- Date diff: the days, months or years from the date to the one given ---
        TestExpectation(name="diff_days", query=lambda f: f.find_all([f.start_date().diff_days(datetime.date(2020, 1, 10))], f.id_().eq(1))),
        TestExpectation(name="diff_months", query=lambda f: f.find_all([f.start_date().diff_months(datetime.date(2020, 5, 29))], f.id_().eq(2))),
        TestExpectation(name="diff_years", query=lambda f: f.find_all([f.start_date().diff_years(datetime.date(2026, 3, 1))], f.id_().eq(3))),
        # --- DateAttribute extra operations ---
        TestExpectation(
            name="day_of_week",
            # 2020-02-29 is a Saturday: ISO day 6 (Monday is 1)
            query=lambda f: f.find_all([f.start_date().day_of_week()], f.id_().eq(2)),
        ),
        TestExpectation(name="subtract_years_one", query=lambda f: f.find_all([f.start_date().subtract_years(1)], f.id_().eq(2))),
        TestExpectation(name="add_timedelta_days", query=lambda f: f.find_all([f.start_date() + datetime.timedelta(days=5)], f.id_().eq(1))),
        TestExpectation(name="sub_timedelta_days", query=lambda f: f.find_all([f.start_date() - datetime.timedelta(days=5)], f.id_().eq(3))),
        # --- DateAttribute comparisons ---
        TestExpectation(name="start_date_eq", query=lambda f: f.find_all([f.id_()], f.start_date().eq(_D2))),
        TestExpectation(name="start_date_gt", query=lambda f: f.find_all([f.id_()], f.start_date() > _D3).order_by(f.id_().ascending())),
        TestExpectation(name="start_date_lt", query=lambda f: f.find_all([f.id_()], f.start_date() < _D2)),
        TestExpectation(name="start_date_ge", query=lambda f: f.find_all([f.id_()], f.start_date() >= _D3).order_by(f.id_().ascending())),
        TestExpectation(name="start_date_le", query=lambda f: f.find_all([f.id_()], f.start_date() <= _D3).order_by(f.id_().ascending())),
        # --- IntegerAttribute comparisons ---
        TestExpectation(name="id_eq_operator", query=lambda f: f.find_all([f.id_()], f.id_() == 1)),
        TestExpectation(name="id_gt", query=lambda f: f.find_all([f.id_()], f.id_() > 1).order_by(f.id_().ascending())),
        TestExpectation(name="id_lt", query=lambda f: f.find_all([f.id_()], f.id_() < 3).order_by(f.id_().ascending())),
        TestExpectation(name="id_ge", query=lambda f: f.find_all([f.id_()], f.id_() >= 2).order_by(f.id_().ascending())),
        TestExpectation(name="id_le", query=lambda f: f.find_all([f.id_()], f.id_() <= 2).order_by(f.id_().ascending())),
    ],
)


# The aggregates of an aggregate: the inner one is worked out for each employee, over their own reports, and the outer one over the groups of the query.
# The sums of the reports' ids are Alice 5 and Bob 4 (Carol and Dave have no reports, so no sum), and the counts of the reports are Alice 2, Bob 1, Carol 0 and Dave 0.
ORGCHART_AGGREGATE_STATISTICS_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="statistics_of_the_sums_of_the_reports_ids",
            query=lambda f: f.find_all([
                f.employees().id_().sum().count().alias("n"), f.employees().id_().sum().min().alias("smallest"),
                f.employees().id_().sum().std().alias("std"), f.employees().id_().sum().var().alias("var"),
                f.employees().id_().sum().std(ddof=0).alias("std0"), f.employees().id_().sum().var(ddof=0).alias("var0")]),
            approximate=True,  # a standard deviation or variance is a double, and a database that works it out as a decimal has more digits of it
        ),
        TestExpectation(
            name="quantiles_of_the_sums_of_the_reports_ids",
            query=lambda f: f.find_all([
                f.employees().id_().sum().quantile(0.25).alias("q25"), f.employees().id_().sum().quantile(0.25, method="inverted_cdf").alias("q25_that_is_there"),
                f.employees().id_().sum().percentile(0.25, ascending=False).alias("p25_from_the_largest")]),
        ),
        # the counts have a tie (Carol and Dave are both 0)
        TestExpectation(
            name="statistics_of_the_counts_of_the_reports",
            query=lambda f: f.find_all([
                f.employees().id_().count().count().alias("n"), f.employees().id_().count().min().alias("smallest"),
                f.employees().id_().count().std().alias("std"), f.employees().id_().count().var().alias("var")]),
            approximate=True,  # a standard deviation or variance is a double, and a database that works it out as a decimal has more digits of it
        ),
        TestExpectation(
            name="quantiles_of_the_counts_of_the_reports",
            query=lambda f: f.find_all([
                f.employees().id_().count().quantile(0.5).alias("median"), f.employees().id_().count().quantile(0.5, method="inverted_cdf").alias("median_that_is_there"),
                f.employees().id_().count().percentile(0.25, ascending=False).alias("p25_from_the_largest")]),
        ),
        # By manager a group has one sum (the group of no manager has Alice's 5, Alice's has Bob's 4) or none (Bob's has Dave's, which is missing), so the deviation of any is missing
        TestExpectation(
            name="count_and_deviation_of_the_sums_of_the_reports_ids_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().count().alias("n"), f.employees().id_().sum().std().alias("std")]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
        ),
    ],
)


# ---------------------------------------------------------------------------
# The logins of the employees: a table of its own, with a datetime column.
# ---------------------------------------------------------------------------

LOGIN_EVENT_FINDER_SPECS = FinderSpec(
    finder_name="LoginEventFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        # --- A datetime column: the time of each login ---
        TestExpectation(name="the_earliest_login_of_each_employee_is_before_a_date_written_as_text",
                        query=lambda f: f.find_all([f.employee().name(), f.logged_in_at().min().alias("first")]).group_by(f.employee().name())
                        .having(f.logged_in_at().min() < "2024-12-31").order_by(f.employee().name().ascending())),
        TestExpectation(name="the_latest_login_of_each_employee_is_at_or_after_a_datetime_written_as_text",
                        query=lambda f: f.find_all([f.employee().name(), f.logged_in_at().max().alias("last")]).group_by(f.employee().name())
                        .having(f.logged_in_at().max() >= "2025-01-01 00:00:00").order_by(f.employee().name().ascending())),
        # --- A datetime moved, compared with a datetime or a date written as text ---
        TestExpectation(name="a_datetime_plus_an_hour_equals_a_datetime_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().add_hours(1).eq("2024-02-29 11:00:00"))),
        TestExpectation(name="a_datetime_plus_a_day_is_after_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().add_days(1) > "2025-01-01").order_by(f.id_().ascending())),
        TestExpectation(name="a_datetime_minus_a_second_equals_a_datetime_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().subtract_seconds(1).eq("2024-12-31 23:59:58"))),
        TestExpectation(name="a_datetime_plus_minutes_is_in_datetimes_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().add_minutes(30).is_in(["2024-02-29 10:30:00", "2024-06-10 11:00:15"])).order_by(f.id_().ascending())),
        # --- A datetime column compared with a datetime written as text, which is ISO: YYYY-MM-DD HH:MM:SS, or a T for the space, or a fraction of a second ---
        TestExpectation(name="a_datetime_column_equals_a_datetime_written_as_text", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2025-01-01 00:00:00"))),
        TestExpectation(name="a_datetime_column_equals_a_datetime_written_with_a_t", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-02-29T10:00:00"))),
        TestExpectation(name="a_datetime_column_equals_a_datetime_written_with_a_fraction", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-12-31 23:59:59.5"))),
        TestExpectation(name="a_datetime_column_equals_a_date_written_as_text_at_midnight", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2025-01-01"))),
        TestExpectation(name="a_datetime_column_is_after_a_date_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at() > "2024-12-31").order_by(f.id_().ascending())),
        TestExpectation(name="a_datetime_column_is_before_a_datetime_written_with_a_fraction",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at() < "2024-03-10 08:55:30.25").order_by(f.id_().ascending())),
        TestExpectation(name="a_datetime_column_is_in_datetimes_and_dates_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_in(["2024-02-29 10:00:00", "2025-01-01"])).order_by(f.id_().ascending())),
        # the number of boundaries crossed from the login to the logout, counted in whole seconds, minutes and so on: the logout of the employee 3 is a quarter of a second before the
        # login, in the same second, and the last login has none
        TestExpectation(
            name="the_difference_between_two_datetime_columns",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().diff_seconds(f.logged_out_at()).alias("seconds"),
                                        f.logged_in_at().diff_minutes(f.logged_out_at()).alias("minutes"), f.logged_in_at().diff_hours(f.logged_out_at()).alias("hours"),
                                        f.logged_in_at().diff_days(f.logged_out_at()).alias("days")]).order_by(f.id_().ascending()),
        ),
        # half a second before the new year is one hour, one day, one month and one year before it, and no week (a Tuesday to a Wednesday)
        TestExpectation(
            name="the_difference_between_a_datetime_column_and_a_datetime",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().diff_hours(datetime.datetime(2025, 1, 1)).alias("hours"),
                                        f.logged_in_at().diff_days(datetime.datetime(2025, 1, 1)).alias("days"), f.logged_in_at().diff_weeks(datetime.datetime(2025, 1, 1)).alias("weeks"),
                                        f.logged_in_at().diff_months(datetime.datetime(2025, 1, 1)).alias("months"),
                                        f.logged_in_at().diff_years(datetime.datetime(2025, 1, 1)).alias("years")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="two_datetime_columns_compared",
            query=lambda f: f.find_all([f.id_()] + _every_comparison(f.logged_in_at(), f.logged_out_at())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="first_day_of_the_week_month_quarter_and_year_of_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().first_day_of_week().alias("week"), f.logged_in_at().first_day_of_month().alias("month"),
                                        f.logged_in_at().first_day_of_quarter().alias("quarter"), f.logged_in_at().first_day_of_year().alias("year")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="weeks_added_to_and_subtracted_from_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().add_weeks(1).alias("next_week"), f.logged_in_at().subtract_weeks(2).alias("two_weeks_before")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a microsecond is carried over a day and a year: Alice's half second plus 750000 is in the new year, and Bob's minus one is in the old one
            name="microseconds_added_to_and_subtracted_from_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().add_microseconds(750000).alias("plus"), f.logged_in_at().subtract_microseconds(1).alias("minus_one"),
                                        f.logged_in_at().subtract_microseconds(500000).alias("minus_half_a_second")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_day_of_the_year_the_day_of_the_week_and_its_name_of_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().day_of_year().alias("day_of_year"), f.logged_in_at().day_of_week().alias("day_of_week"),
                                        f.logged_in_at().day_of_week_name().alias("name_of_the_day")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_most_recent_and_the_previous_day_of_the_week_of_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().most_recent_day_of_week(DayOfWeek.MONDAY).alias("recent_monday"),
                                        f.logged_in_at().most_recent_day_of_week(DayOfWeek.SUNDAY).alias("recent_sunday"),
                                        f.logged_in_at().previous_day_of_week(DayOfWeek.SUNDAY).alias("previous_sunday"),
                                        f.logged_in_at().previous_day_of_week(DayOfWeek.WEDNESDAY).alias("previous_wednesday")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # Alice's 23:59:59.5 has the whole second 59 and no more; Bob's midnight is all zeros
            name="the_hour_minute_and_second_of_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().hour().alias("hour"), f.logged_in_at().minute().alias("minute"),
                                        f.logged_in_at().second().alias("second")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the microseconds are those after the whole second: Alice's half second is 500000 and her second is 59, Carol's quarter is 250000, and a whole second has none
            name="the_microsecond_of_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().second().alias("second"), f.logged_in_at().microsecond().alias("microsecond")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # an hour is carried over a day, a year and a leap day: Alice's plus 24 hours is in the new year, and the leap day's is the first of March
            name="hours_added_to_and_subtracted_from_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().add_hours(1).alias("plus_1"), f.logged_in_at().subtract_hours(1).alias("minus_1"),
                                        f.logged_in_at().add_hours(24).alias("plus_24")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="minutes_and_seconds_added_to_and_subtracted_from_a_datetime_column",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().add_minutes(1).alias("plus_minute"), f.logged_in_at().subtract_minutes(1).alias("minus_minute"),
                                        f.logged_in_at().add_seconds(1).alias("plus_second"), f.logged_in_at().subtract_seconds(1).alias("minus_second")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a negative number goes the other way: adding -3 hours subtracts them, and subtracting -30 seconds adds them
            name="a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().add_hours(-3).alias("plus_minus_3_hours"), f.logged_in_at().subtract_seconds(-30).alias("minus_minus_30_seconds"),
                                        f.logged_in_at().add_minutes(-90).alias("plus_minus_90_minutes")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the boundaries crossed up to the new year: Alice's half second before it crosses one hour, minute, second and day, and Bob's midnight crosses none
            name="the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime",
            query=lambda f: f.find_all([f.id_(), f.logged_in_at().diff_hours(datetime.datetime(2025, 1, 1)).alias("hours"),
                                        f.logged_in_at().diff_minutes(datetime.datetime(2025, 1, 1)).alias("minutes"),
                                        f.logged_in_at().diff_seconds(datetime.datetime(2025, 1, 1)).alias("seconds"),
                                        f.logged_in_at().diff_days(datetime.datetime(2025, 1, 1)).alias("days")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a datetime with microseconds is compared to the microsecond: Alice's 23:59:59.5 is not after 23:59:59.75, and is after 23:59:59.25
            name="a_datetime_column_is_compared_with_a_datetime_that_has_microseconds",
            query=lambda f: f.find_all([f.id_(), (f.logged_in_at() > datetime.datetime(2024, 12, 31, 23, 59, 59, 750000)).alias("after_75"),
                                        (f.logged_in_at() > datetime.datetime(2024, 12, 31, 23, 59, 59, 250000)).alias("after_25"),
                                        (f.logged_in_at() == datetime.datetime(2024, 12, 31, 23, 59, 59, 500000)).alias("is_50")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_column_is_compared_with_a_datetime",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at() > datetime.datetime(2024, 12, 31, 23, 59, 59)).order_by(f.id_().ascending()),
        ),
        TestExpectation(name="the_earliest_and_latest_login", query=lambda f: f.find_all([f.logged_in_at().min().alias("first"), f.logged_in_at().max().alias("last")])),
        TestExpectation(
            name="the_employee_of_each_login",
            query=lambda f: f.find_all([f.id_(), f.employee().name()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_column_is_not_equal_to_a_datetime",
            query=lambda f: f.find_all([f.id_()], f.logged_out_at() != datetime.datetime(2025, 1, 1, 0, 0, 1)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the hour of a datetime compared with a number: 23, 0, 8, 10, 23 and 10
            name="the_hour_of_a_datetime_column_is_compared_with_a_number",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().hour() >= 10).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # only the login that crosses an hour (23:59:59 to 00:00:00) has a difference in hours over 0
            name="the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().diff_hours(f.logged_out_at()) > 0).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the time between the two is 0, 1s, -0.25s, missing, 1s and 30s: only the 3rd is negative, by a fraction of a second
            name="an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta",
            query=lambda f: f.find_all([f.id_()], (f.logged_out_at() - f.logged_in_at()) < datetime.timedelta(0)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="an_interval_is_compared_with_a_timedelta_of_microseconds",
            query=lambda f: f.find_all([f.id_()], (f.logged_out_at() - f.logged_in_at()) > datetime.timedelta(microseconds=500000)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # sorted by the interval, a missing one first, then the same intervals by id
            name="sorted_by_an_interval",
            query=lambda f: f.find_all([f.id_()]).order_by((f.logged_out_at() - f.logged_in_at()).ascending(), f.id_().ascending()),
        ),
        TestExpectation(
            name="an_interval_in_a_when",
            query=lambda f: f.find_all([f.id_(), when((f.logged_out_at() - f.logged_in_at()) > datetime.timedelta(microseconds=500000)).then("long").otherwise("short").alias("length")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a datetime column against a date, which is midnight: before 2024-12-31 00:00:00
            name="a_datetime_column_is_compared_with_a_date",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at() <= datetime.date(2024, 12, 31)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the login 2 is at exactly midnight on 2025-01-01, so it is equal to the date
            name="a_datetime_column_at_midnight_is_equal_to_a_date",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at() >= datetime.date(2025, 1, 1)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_column_is_in_a_list",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_in([datetime.datetime(2024, 12, 31, 23, 59, 59), datetime.datetime(2025, 1, 1)]))
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a date in the list is midnight: the login 2 is at midnight on 2025-01-01, and the login 4 is the datetime
            name="a_datetime_column_is_in_a_list_of_a_date_and_a_datetime",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_in([datetime.date(2025, 1, 1), datetime.datetime(2024, 2, 29, 10, 0, 0)]))
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_column_is_in_a_list_of_dates",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_in([datetime.date(2025, 1, 1), datetime.date(2024, 12, 31)]))
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_column_is_not_in_a_list",
            query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_not_in([datetime.datetime(2024, 12, 31, 23, 59, 59), datetime.datetime(2025, 1, 1)]))
                             .order_by(f.id_().ascending()),
        ),
    ],
)


# The employees, read through their logins: Dave has none, so what is read through his logins is missing.
EMPLOYEE_LOGIN_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="an_employee_with_no_login_has_none_of_its_values",
            query=lambda f: f.find_all([f.name(), f.logins().logged_in_at()]).order_by(f.id_().ascending(), f.logins().logged_in_at().ascending()),
        ),
        # --- A navigation filtered by the value of a property, of each type: a Date and a DateTime (an employee with no match has none) ---
        TestExpectation(
            name="a_navigation_is_filtered_by_a_datetime",
            query=lambda f: f.find_all([f.name(), f.logins(loggedInAt=datetime.datetime(2024, 2, 29, 10, 0, 0)).id_().alias("login")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_navigation_is_filtered_by_a_date",
            # the managers that started on the last day of 2019 are Alice: her reports Bob and Carol have her as their manager
            query=lambda f: f.find_all([f.name(), f.manager(startDate=datetime.date(2019, 12, 31)).name().alias("manager")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_employees_who_have_logged_in",
            query=lambda f: f.find_all([f.name()], f.logins().exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_employees_who_have_never_logged_in",
            query=lambda f: f.find_all([f.name()], f.logins().not_exists()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_employees_who_logged_in_during_february_2024",
            query=lambda f: f.find_all([f.name()], f.logins().logged_in_at().first_day_of_month().eq(datetime.date(2024, 2, 1)))
                             .order_by(f.id_().ascending()),
        ),
    ],
)


# --- A column compared with another of its type, in tables of their own that are milestoned: less, less or equal, greater, greater or equal, equal and not equal, as columns. Where the second
# is missing nothing is less, greater or equal to it, and the first is not equal to it (a missing value is not a value, as it is in a filter) ---
_NOW = "2024-06-01 00:00:00"  # after the first row of the employee 1 was replaced
_BEFORE = "2023-06-01 00:00:00"  # when that first row was the one that held

LEVEL_FINDER_SPECS = FinderSpec(
    finder_name="LevelFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="two_integer_columns_compared",
            query=lambda f: f.find_all(None, _NOW, [f.id_()] + _every_comparison(f.level(), f.band())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the employee 1 was at level 5 in band 2 then, so the first is greater
            name="two_integer_columns_compared_as_they_were",
            query=lambda f: f.find_all(None, _BEFORE, [f.id_()] + _every_comparison(f.level(), f.band())).order_by(f.id_().ascending()),
        ),
        # --- where the grouping changes the answer: levels 3, 2, 7 and 4 in bands 3, 5, 4 and none ---
        TestExpectation(
            # level + (band * 2) with no brackets, for the multiplication is done first: 9, 12, 15 (and not (3 + 3) * 2 = 12, 14, 22)
            name="a_product_inside_a_sum_needs_no_brackets",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), (f.level() + f.band() * 2).alias("sum")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # level * (band + 1): 12, 12, 35 (and not level * band + 1 = 10, 11, 29)
            name="a_sum_inside_a_product_needs_brackets",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), (f.level() * (f.band() + 1)).alias("product")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # (level - band) - 1 and level - (band - 1) differ by 2 (-1, -4, 2 and 1, -2, 4)
            name="a_difference_of_a_difference_takes_its_brackets_where_they_are",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), ((f.level() - f.band()) - 1).alias("left"), (f.level() - (f.band() - 1)).alias("right")])
                             .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a column against an expression of another, the expression on the left: only the employee 2 has twice its level under its band
            name="an_expression_of_a_column_is_less_than_another_column",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.level() * 2 < f.band()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # sorted by an expression of two columns: band - level is 0, 3, -3 and missing, and a missing value is first
            name="sorted_by_an_arithmetic_expression",
            query=lambda f: f.find_all(None, _NOW, [f.id_()]).order_by((f.band() - f.level()).ascending(), f.id_().ascending()),
        ),
        TestExpectation(
            name="an_integer_column_is_none",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.band().is_none()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="an_integer_column_is_not_none",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.band().is_not_none()).order_by(f.id_().ascending()),
        ),
        # --- a value is not equal to a column that is missing for one row (the employee 4 has no band) ---
        TestExpectation(
            name="an_integer_column_is_not_equal_to_a_value",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.band() != 5).order_by(f.id_().ascending()),
        ),
        # --- the type of the processing time: a date is a date literal, a datetime a timestamp even at midnight (the rows replaced at 2024-01-01 00:00:00) ---
        TestExpectation(
            name="a_date_as_the_processing_time",
            query=lambda f: f.find_all(None, datetime.date(2023, 6, 1), [f.id_(), f.level(), f.band()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_date_as_the_processing_time_on_the_day_a_row_was_replaced",
            query=lambda f: f.find_all(None, datetime.date(2024, 1, 1), [f.id_(), f.level(), f.band()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_datetime_at_midnight_as_the_processing_time",
            query=lambda f: f.find_all(None, datetime.datetime(2024, 1, 1, 0, 0, 0), [f.id_(), f.level(), f.band()]).order_by(f.id_().ascending()),
        ),
    ],
)

SALARY_FINDER_SPECS = FinderSpec(
    finder_name="SalaryFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="two_decimal_columns_compared",
            query=lambda f: f.find_all(None, _NOW, [f.id_()] + _every_comparison(f.salary(), f.budget())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the budget less 1000 (49000, 44000, 59000) is under the salary of the employees 1 and 3 only
            name="an_expression_of_a_decimal_column_is_less_than_another_column",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.budget() - 1000 < f.salary()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_decimal_column_is_not_equal_to_a_value",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.budget() != decimal.Decimal("50000")).order_by(f.id_().ascending()),
        ),
        # a column against an expression of another: only the employee 3 is paid (61000.25) more than the budget plus 1000 (61000)
        TestExpectation(
            name="a_decimal_column_is_greater_than_an_expression_of_another",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.salary() > f.budget() + 1000).order_by(f.id_().ascending()),
        ),
    ],
)

REVIEW_FINDER_SPECS = FinderSpec(
    finder_name="ReviewFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="two_date_columns_compared",
            query=lambda f: f.find_all(None, _NOW, [f.id_()] + _every_comparison(f.due_date(), f.reviewed_on())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="two_double_columns_compared",
            query=lambda f: f.find_all(None, _NOW, [f.id_()] + _every_comparison(f.rating(), f.target_rating())).order_by(f.id_().ascending()),
        ),
        # the number of boundaries crossed from the due date to the day it was done (negative when it was done early; missing when it has not been done): the employee 2 was
        # reviewed the day after the due day (a leap day, a Saturday to the Sunday, in a new month) and the employee 3 the day before (a Monday back to a Sunday, in the month before)
        TestExpectation(
            name="the_difference_between_two_date_columns",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), f.due_date().diff_days(f.reviewed_on()).alias("days"), f.due_date().diff_weeks(f.reviewed_on()).alias("weeks"),
                                                    f.due_date().diff_months(f.reviewed_on()).alias("months"), f.due_date().diff_years(f.reviewed_on()).alias("years")])
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_difference_between_a_date_column_and_a_date",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), f.due_date().diff_days(datetime.date(2024, 6, 15)).alias("days"),
                                                    f.due_date().diff_weeks(datetime.date(2024, 6, 15)).alias("weeks"),
                                                    f.due_date().diff_months(datetime.date(2024, 6, 15)).alias("months"),
                                                    f.due_date().diff_years(datetime.date(2024, 6, 15)).alias("years")]).order_by(f.id_().ascending()),
        ),
        # only the employee 3 has a rating (6.25) above 1.5 times the target (5.25)
        TestExpectation(
            name="a_double_column_is_greater_than_an_expression_of_another",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.rating() > f.target_rating() * 1.5).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_double_column_is_not_equal_to_a_value",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.target_rating() != 1.5).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_date_column_is_not_equal_to_a_date",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.reviewed_on() != datetime.date(2019, 12, 31)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_boolean_column_is_not_equal_to_a_value",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() != True).order_by(f.id_().ascending()),  # noqa: E712
        ),
        TestExpectation(
            # approved is the same as a rating over 2 for the employees 3, 5, 6 and 7, and not for 1 and 2; the employee 4 has no approved, which is not equal to a value
            name="a_boolean_column_is_equal_to_a_comparison",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() == (f.rating() > 2.0)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_boolean_column_is_not_equal_to_a_comparison",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() != (f.rating() > 2.0)).order_by(f.id_().ascending()),
        ),
        # --- Two boolean columns: approved and signed off, each of which can be missing (the reviews 4 and 5) ---
        TestExpectation(
            # both are true (1, 7) or both false (6)
            name="a_boolean_column_is_equal_to_another_boolean_column",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() == f.signed_off()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # they differ (2, 3), and a missing value is different from any value, as it is from a value written in the query (4, 5)
            name="a_boolean_column_is_not_equal_to_another_boolean_column",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() != f.signed_off()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the comparison read as a value: true or false, never missing; a missing value is different from a value (4, 5)
            name="two_boolean_columns_compared_are_a_value_of_each_row",
            query=lambda f: f.find_all(None, _NOW, [f.id_(), (f.approved() == f.signed_off()).alias("same")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="two_boolean_columns_are_both_true",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() & f.signed_off()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # either is true: a missing value does not stop the other from being true (4, 5)
            name="either_of_two_boolean_columns_is_true",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved() | f.signed_off()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a date column against a datetime at noon: a date is midnight, so 2019-12-31 is before it
            name="a_date_column_is_compared_with_a_datetime",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.due_date() <= datetime.datetime(2019, 12, 31, 12, 0, 0)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a list of a double and a whole number: 1.5 and 4 (rating 4.0)
            name="a_double_column_is_in_a_list_of_numbers",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.rating().is_in([1.5, 4])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the employee 4 has no target rating, which is not in the list
            name="a_double_column_that_can_be_missing_is_not_in_a_list",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.target_rating().is_not_in([1.5, 3])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_boolean_column_is_in_a_list",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved().is_in([True])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_boolean_column_that_can_be_missing_is_not_in_a_list",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.approved().is_not_in([True])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_date_column_that_can_be_missing_is_not_in_a_list",
            query=lambda f: f.find_all(None, _NOW, [f.id_()], f.reviewed_on().is_not_in([datetime.date(2019, 12, 31)])).order_by(f.id_().ascending()),
        ),
    ],
)
