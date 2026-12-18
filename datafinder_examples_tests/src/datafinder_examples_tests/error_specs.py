"""
Test specifications for the queries that are refused, using companies_mapping.md.

A spec of an error has no rows: its JSON says what the query must raise, ``"error": {"kind": ..., "message": ...}``, in place of the file of a result. The kind says what went wrong,
not what class is raised (each language maps it to its own): ``type`` is a value of the wrong type for what it is used as, ``value`` one of the right type that is not allowed (out of range,
empty, repeated, a name that is not there), and ``unsupported`` a query that the finder cannot answer. ``message`` is the message, whole. The query is refused
as it is made or as it is run, but never by the database: the same error is raised for every engine, and no SQL is sent.

    companies — id INT, name VARCHAR, category VARCHAR, embedding VECTOR(3)
"""
import datetime
from typing import Any

from datafinder import constant, exists, when
from datafinder.expressions import count_all
from datafinder_examples_tests.business_range_specs import BUSINESS_RANGE_MAPPING
from datafinder_examples_tests.finance_specs import FINANCE_MAPPING
from datafinder_examples_tests.orgchart_specs import ORGCHART_MAPPING
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

_NOT_A_CONDITION: Any = 5  # not a condition or a function of a row: the type is hidden so that the query can be written
_NOT_A_VALUE: Any = [1]  # a list is not a value of a column: the type is hidden so that the query can be written


def _grouped(f):
    return f.find_all([f.category(), f.id_().sum()]).group_by(f.category())


def _quantile_by(method: str):
    return lambda f: f.find_all([f.id_().quantile(0.5, method=method)])


COMPANY_ERROR_FINDER_SPECS = FinderSpec(
    finder_name="CompanyFinder",
    mapping_file="companies_mapping.md",
    expectations=[
        # --- the arguments of an expression: a number is combined with a number, and text with text ---
        TestExpectation(name="a_number_plus_text", query=lambda f: f.find_all([f.id_() + "x"])),
        TestExpectation(name="a_number_plus_a_boolean", query=lambda f: f.find_all([f.id_() + True])),
        TestExpectation(name="text_joined_with_a_number", query=lambda f: f.find_all([f.name() + 1])),
        TestExpectation(name="a_function_of_text_joined_with_a_number", query=lambda f: f.find_all([f.name().upper() + 1])),
        TestExpectation(name="a_number_that_is_not_a_number_is_refused", query=lambda f: f.find_all([f.id_() + float("nan")])),
        TestExpectation(name="a_number_that_is_infinite_is_refused", query=lambda f: f.find_all([f.id_() + float("inf")])),
        TestExpectation(name="a_constant_that_is_infinite_is_refused", query=lambda f: f.find_all([f.id_(), constant(float("-inf")).alias("x")])),
        TestExpectation(name="a_value_to_compare_with_that_is_a_list", query=lambda f: f.find_all([f.id_()], f.name().upper().eq([1]))),
        TestExpectation(name="a_constant_that_is_a_list", query=lambda f: f.find_all([constant(_NOT_A_VALUE).alias("x")])),
        TestExpectation(name="a_default_for_a_missing_value_that_is_a_date", query=lambda f: f.find_all([f.name().fill_null(datetime.date(2020, 1, 1))])),
        TestExpectation(name="is_in_of_no_values", query=lambda f: f.find_all([f.id_()], f.id_().is_in([]))),
        TestExpectation(name="is_not_in_of_no_values", query=lambda f: f.find_all([f.id_()], f.id_().is_not_in([]))),
        # --- a comparison is of like with like: the database would refuse these, each in its own words, or read the text as a name ---
        TestExpectation(name="a_number_compared_with_text", query=lambda f: f.find_all([f.id_()], f.id_().eq("x"))),
        TestExpectation(name="text_compared_with_a_number", query=lambda f: f.find_all([f.id_()], f.name().eq(1))),
        TestExpectation(name="a_number_column_compared_with_a_text_column", query=lambda f: f.find_all([f.id_()], f.id_().eq(f.name()))),
        TestExpectation(name="a_number_ordered_against_a_text_column", query=lambda f: f.find_all([f.id_()], f.id_() < f.name())),
        TestExpectation(name="is_in_of_a_number_and_text", query=lambda f: f.find_all([f.id_()], f.id_().is_in([1, "a"]))),
        TestExpectation(name="is_in_with_a_missing_value", query=lambda f: f.find_all([f.id_()], f.id_().is_in([1, None]))),
        TestExpectation(name="is_not_in_with_a_missing_value", query=lambda f: f.find_all([f.id_()], f.id_().is_not_in([None, 2]))),
        # --- a conditional: a condition, and branches of one type ---
        TestExpectation(name="when_of_a_column_that_is_not_a_condition", query=lambda f: f.find_all([when(f.id_()).then(1).otherwise(2)])),
        TestExpectation(name="when_with_branches_of_a_number_and_text", query=lambda f: f.find_all([when(f.id_() > 1).then(1).otherwise("a")])),
        TestExpectation(name="when_with_a_later_branch_of_another_type",
                        query=lambda f: f.find_all([when(f.id_() > 1).then(1).when(f.id_() > 3).then("a").otherwise(2)])),
        TestExpectation(name="when_with_a_date_and_a_number",
                        query=lambda f: f.find_all([when(f.id_() > 1).then(datetime.date(2020, 1, 1)).otherwise(1)])),
        TestExpectation(name="when_with_a_branch_that_is_a_list", query=lambda f: f.find_all([when(f.id_() > 1).then([1]).otherwise(2)])),
        # --- text cut by a range of characters ---
        TestExpectation(name="text_cut_at_a_single_position", query=lambda f: f.find_all([f.name()[1]])),
        TestExpectation(name="text_cut_with_a_step_of_2", query=lambda f: f.find_all([f.name()[::2]])),
        TestExpectation(name="text_cut_with_a_step_of_minus_2", query=lambda f: f.find_all([f.name()[::-2]])),
        TestExpectation(name="text_cut_to_a_negative_stop", query=lambda f: f.find_all([f.name()[:-1]])),
        TestExpectation(name="text_cut_to_the_position_it_starts_at", query=lambda f: f.find_all([f.name()[3:3]])),
        TestExpectation(name="text_cut_to_a_stop_before_the_start", query=lambda f: f.find_all([f.name()[3:1]])),
        TestExpectation(name="text_cut_from_a_negative_start_to_a_stop", query=lambda f: f.find_all([f.name()[-3:5]])),
        # --- aggregates and windows ---
        TestExpectation(name="a_standard_deviation_with_ddof_2", query=lambda f: f.find_all([f.id_().std(ddof=2)])),
        TestExpectation(name="a_variance_with_ddof_below_0", query=lambda f: f.find_all([f.id_().var(ddof=-1)])),
        TestExpectation(name="a_percentile_above_1", query=lambda f: f.find_all([f.id_().percentile(1.5)])),
        TestExpectation(name="a_percentile_below_0", query=lambda f: f.find_all([f.id_().percentile(-0.1)])),
        TestExpectation(name="a_percentile_of_nan", query=lambda f: f.find_all([f.id_().percentile(float("nan"))])),
        TestExpectation(name="a_quantile_method_that_is_not_linear_or_inverted_cdf", query=lambda f: f.find_all([f.id_().quantile(0.5, method="nearest")])),
        TestExpectation(name="a_percentile_of_95", query=lambda f: f.find_all([f.id_().percentile(95)])),
        TestExpectation(name="a_percentile_of_a_boolean", query=lambda f: f.find_all([f.id_().percentile(True)])),
        TestExpectation(name="a_percentile_of_text", query=lambda f: f.find_all([f.id_().percentile("0.5")])),
        TestExpectation(name="a_quantile_of_50", query=lambda f: f.find_all([f.id_().quantile(50)])),
        TestExpectation(name="a_quantile_method_lower", query=_quantile_by("lower")),
        TestExpectation(name="a_quantile_method_higher", query=_quantile_by("higher")),
        TestExpectation(name="a_quantile_method_midpoint", query=_quantile_by("midpoint")),
        TestExpectation(name="a_quantile_method_hazen", query=_quantile_by("hazen")),
        TestExpectation(name="a_quantile_method_median_unbiased", query=_quantile_by("median_unbiased")),
        TestExpectation(name="a_percentile_in_a_window", query=lambda f: f.find_all([f.id_().percentile(0.5).over()])),
        TestExpectation(name="a_rank_with_a_direction_and_an_order",
                        query=lambda f: f.find_all([f.id_().rank(ascending=False, order_by=[f.id_().ascending()])])),
        # --- a filter and a grouping are of the columns of a row: an aggregate is of the groups ---
        TestExpectation(name="an_aggregate_in_a_filter", query=lambda f: f.find_all([f.id_()], f.id_().sum() > 1)),
        TestExpectation(name="a_count_in_a_filter", query=lambda f: f.find_all([f.id_()], count_all() > 1)),
        TestExpectation(name="an_aggregate_in_a_group_by", query=lambda f: f.find_all([f.id_().sum()]).group_by(f.id_().sum())),
        # --- the steps that follow a query ---
        TestExpectation(name="select_of_a_column_that_is_not_there", query=lambda f: f.find_all([f.name()]).select("nope")),
        TestExpectation(name="a_column_of_a_result_that_is_not_there", query=lambda f: f.find_all([f.name()])["nope"]),
        TestExpectation(name="select_of_a_column_named_twice", query=lambda f: f.find_all([f.name(), f.name()]).select("name")),
        TestExpectation(name="a_query_that_selects_nothing", query=lambda f: f.find_all([])),
        TestExpectation(name="a_date_given_to_a_class_with_no_milestoning", query=lambda f: f.find_all("2024-01-02", [f.id_()])),
        TestExpectation(name="a_negative_offset", query=lambda f: f.find_all([f.name()]).order_by(f.id_().ascending()).offset(-1)),
        TestExpectation(name="a_negative_limit", query=lambda f: f.find_all([f.name()]).limit(-1)),
        TestExpectation(name="a_slice_that_ends_before_it_starts", query=lambda f: f.find_all([f.name()]).slice(5, 2)),
        TestExpectation(name="group_by_after_distinct", query=lambda f: f.find_all([f.category()]).distinct().group_by(f.category())),
        TestExpectation(name="concatenate_of_results_with_different_columns", query=lambda f: f.find_all([f.name()]).concatenate(f.find_all([f.id_()]))),
        # --- a vector: of the length of the column, of finite numbers; and the rows nearest to it ---
        TestExpectation(name="a_vector_of_the_wrong_length", query=lambda f: f.find_all([f.embedding().cosine_distance([1.0, 2.0])])),
        TestExpectation(name="a_vector_with_no_numbers", query=lambda f: f.find_all([f.embedding().l2_distance([])])),
        TestExpectation(name="a_vector_with_a_number_that_is_not_a_number", query=lambda f: f.find_all([f.embedding().cosine_distance([1.0, 2.0, float("nan")])])),
        TestExpectation(name="a_vector_with_an_infinite_number", query=lambda f: f.find_all([f.embedding().cosine_distance([1.0, 2.0, float("inf")])])),
        TestExpectation(name="nearest_of_no_rows",
                        query=lambda f: f.find_all([f.id_(), f.embedding().cosine_distance([1.0, 0.0, 0.0]).alias("d")]).nearest(f.embedding().cosine_distance([1.0, 0.0, 0.0]), 0)),
        TestExpectation(name="nearest_of_a_column_that_is_not_a_distance", query=lambda f: f.find_all([f.id_()]).nearest(f.id_(), 2)),
        # --- the steps of a result ---
        TestExpectation(name="a_join_of_results_with_a_column_of_the_same_name",
                        query=lambda f: f.find_all([f.id_(), f.name()]).join(f.find_all([f.id_(), f.category()]), lambda a, b: a.id == b.id, how="inner")),
        TestExpectation(name="a_join_that_is_not_one_of_the_kinds",
                        query=lambda f: f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: a.id == b.other, how="cross")),
        TestExpectation(name="a_join_condition_that_is_not_a_function",
                        query=lambda f: f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), _NOT_A_CONDITION, how="inner")),
        TestExpectation(name="a_join_condition_that_is_not_a_comparison",
                        query=lambda f: f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: _NOT_A_CONDITION, how="inner")),
        TestExpectation(name="an_exists_of_a_condition_that_is_not_a_function",
                        query=lambda f: f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), _NOT_A_CONDITION))),
        TestExpectation(name="an_exists_of_a_condition_that_is_not_a_comparison",
                        query=lambda f: f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), lambda s: _NOT_A_CONDITION))),
        TestExpectation(name="a_group_by_key_that_is_an_expression_with_no_name",
                        query=lambda f: f.find_all([f.id_(), f.name()]).group_by(lambda r: r.name.upper())),
        TestExpectation(name="a_group_by_of_functions_and_attributes",
                        query=lambda f: f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id, f.name())),
        TestExpectation(name="an_aggregate_of_no_columns", query=lambda f: f.find_all([f.id_()]).aggregate()),
        TestExpectation(name="an_aggregate_column_that_is_not_an_aggregate", query=lambda f: f.find_all([f.id_()]).aggregate(total=lambda r: r.id)),
        TestExpectation(name="an_aggregate_column_named_as_its_key",
                        query=lambda f: f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id).aggregate(id=lambda r: r.name.count())),
        TestExpectation(name="a_having_after_distinct", query=lambda f: _grouped(f).distinct().having(f.id_().sum() > 1)),
        TestExpectation(name="a_having_after_an_order", query=lambda f: _grouped(f).order_by(f.category().ascending()).having(f.id_().sum() > 1)),
        TestExpectation(name="a_having_after_an_offset", query=lambda f: _grouped(f).offset(1).having(f.id_().sum() > 1)),
        TestExpectation(name="a_having_after_a_limit", query=lambda f: _grouped(f).limit(1).having(f.id_().sum() > 1)),
        TestExpectation(name="an_order_by_a_column_the_result_does_not_show_after_a_limit",
                        query=lambda f: f.find_all([f.id_()]).limit(3).order_by(f.name().ascending())),
        TestExpectation(name="two_columns_of_a_view_with_the_same_name", query=lambda f: f.find_all([f.id_(), f.id_()]).to_view("v", "s")),
        TestExpectation(name="a_view_of_a_union",
                        query=lambda f: f.find_all([f.id_()]).concatenate(f.find_all([f.id_()])).to_view("v", "s")),
        # --- a view has no order and no limit, and a name that is a plain identifier ---
        TestExpectation(name="a_view_with_an_order", query=lambda f: f.find_all([f.id_()]).order_by(f.id_().ascending()).to_view("v", "s")),
        TestExpectation(name="a_distinct_view", query=lambda f: f.find_all([f.id_()]).distinct().to_view("v", "s")),
        TestExpectation(name="a_view_with_an_offset", query=lambda f: f.find_all([f.id_()]).offset(1).to_view("v", "s")),
        TestExpectation(name="a_view_with_a_filter_on_its_groups",
                        query=lambda f: f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).having(f.id_().sum() > 1).to_view("v", "s")),
        TestExpectation(name="a_view_with_a_limit", query=lambda f: f.find_all([f.id_()]).limit(1).to_view("v", "s")),
        TestExpectation(name="a_view_with_a_schema_that_is_not_an_identifier", query=lambda f: f.find_all([f.id_()]).to_view("v", "bad schema")),
        TestExpectation(name="a_view_with_a_name_of_a_statement", query=lambda f: f.find_all([f.id_()]).to_view("v; DROP TABLE x", "s")),
        TestExpectation(name="a_view_with_a_name_that_is_not_an_identifier", query=lambda f: f.find_all([f.id_()]).to_view("1 bad", "s")),
    ],
)


# The dates a query is given, on a table that has them (the trades: a business date and a processing time).
TRADE_ERROR_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(name="a_processing_time_written_in_another_format", query=lambda f: f.find_all(None, "01/06/2024", [f.symbol()])),
        TestExpectation(name="a_processing_time_that_is_a_number", query=lambda f: f.find_all(None, 20240601, [f.symbol()])),
        TestExpectation(name="a_view_with_a_processing_time", query=lambda f: f.find_all(None, "2024-06-01 00:00:00", [f.symbol()]).to_view("v", "s")),
    ],
)


# The business dates a query is given, on a table that has a business date range (the rates).
BUSINESS_RANGE_ERROR_FINDER_SPECS = FinderSpec(
    finder_name="RateFinder",
    mapping_file=BUSINESS_RANGE_MAPPING,
    expectations=[
        TestExpectation(name="a_business_date_written_in_another_format", query=lambda f: f.find_all("01/06/2024", None, [f.code()])),
        TestExpectation(name="a_business_date_that_is_a_number", query=lambda f: f.find_all(20240601, None, [f.code()])),
        TestExpectation(name="a_date_range_with_no_start", query=lambda f: f.find_for_date_range(None, "2024-12-31", None, [f.code()])),
        TestExpectation(name="a_date_range_with_no_end", query=lambda f: f.find_for_date_range("2024-01-01", None, None, [f.code()])),
        TestExpectation(name="a_date_range_with_no_start_and_no_end", query=lambda f: f.find_for_date_range(None, None, None, [f.code()])),
        TestExpectation(name="a_view_with_a_business_date", query=lambda f: f.find_all("2024-01-01", None, [f.code()]).to_view("v", "s")),
        TestExpectation(name="a_view_of_a_date_range", query=lambda f: f.find_for_date_range("2024-01-01", "2024-12-31", None, [f.code()]).to_view("v", "s")),
        TestExpectation(name="a_date_range_written_in_another_format", query=lambda f: f.find_for_date_range("01/01/2024", "2024-12-31", None, [f.code()])),
    ],
)


# A date or a datetime written as text is read as ISO 8601 and nothing else.
ORGCHART_ERROR_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(name="a_date_written_day_first", query=lambda f: f.find_all([f.id_()], f.start_date().eq("15/01/2024"))),
        TestExpectation(name="a_date_without_zero_padding", query=lambda f: f.find_all([f.id_()], f.start_date().eq("2024-1-5"))),
        TestExpectation(name="a_date_without_dashes", query=lambda f: f.find_all([f.id_()], f.start_date() > "20240115")),
        TestExpectation(name="a_day_that_does_not_exist", query=lambda f: f.find_all([f.id_()], f.start_date().eq("2023-02-29"))),
        TestExpectation(name="a_date_column_compared_with_a_datetime_written_as_text", query=lambda f: f.find_all([f.id_()], f.start_date().eq("2024-01-15 10:30:00"))),
        TestExpectation(name="a_date_in_a_list_written_day_first", query=lambda f: f.find_all([f.id_()], f.start_date().is_in(["2024-01-15", "15/01/2024"]))),
        TestExpectation(name="a_date_plus_a_day_compared_with_a_datetime_written_as_text",
                        query=lambda f: f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-01-01 10:00:00"))),
        TestExpectation(name="the_first_day_of_the_month_compared_with_a_date_written_day_first",
                        query=lambda f: f.find_all([f.id_()], f.start_date().first_day_of_month().eq("01/03/2021"))),
        TestExpectation(name="a_date_column_compared_with_text_that_is_not_a_date", query=lambda f: f.find_all([f.id_()], f.start_date().ne("yesterday"))),
    ],
)


LOGIN_EVENT_ERROR_FINDER_SPECS = FinderSpec(
    finder_name="LoginEventFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(name="a_datetime_written_with_a_time_zone", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30:00Z"))),
        TestExpectation(name="a_datetime_written_with_an_offset", query=lambda f: f.find_all([f.id_()], f.logged_in_at() > "2024-01-15T10:30:00+01:00")),
        TestExpectation(name="a_datetime_without_seconds", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30"))),
        TestExpectation(name="a_datetime_with_an_hour_that_does_not_exist", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 24:00:00"))),
        TestExpectation(name="a_datetime_with_seven_digits_of_fraction", query=lambda f: f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30:00.1234567"))),
        TestExpectation(name="a_datetime_plus_an_hour_compared_with_text_that_is_not_a_datetime",
                        query=lambda f: f.find_all([f.id_()], f.logged_in_at().add_hours(1).eq("tomorrow"))),
        TestExpectation(name="a_datetime_in_a_list_that_is_not_a_datetime", query=lambda f: f.find_all([f.id_()], f.logged_in_at().is_not_in(["2024-01-15", "tomorrow"]))),
    ],
)
