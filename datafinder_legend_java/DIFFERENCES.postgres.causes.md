# The differences on postgres, by cause

350 differences, each in one cause (`tools/categorize_differences.py`, from `DIFFERENCES.postgres.md`).

| kind | differences |
|---|---|
| finder | 15 |
| translation | 161 |
| harness | 18 |
| legend | 73 |
| unexplained | 1 |
| semantics | 82 |

## The spec expects the finder to refuse the query; Legend runs it (15, finder)

The finder checks these before it sends anything (NaN, an empty list for `is_in`, a malformed date, a `having` before a `group_by`). Legend has no such checks.

- `companies/company_error/a_constant_that_is_a_list`
- `companies/company_error/a_constant_that_is_infinite_is_refused`
- `companies/company_error/a_date_given_to_a_class_with_no_milestoning`
- `companies/company_error/a_having_after_a_limit`
- `companies/company_error/a_having_after_an_offset`
- `companies/company_error/a_having_after_an_order`
- `companies/company_error/a_having_after_distinct`
- `companies/company_error/a_number_that_is_infinite_is_refused`
- `companies/company_error/a_number_that_is_not_a_number_is_refused`
- `companies/company_error/is_in_of_no_values`
- `companies/company_error/is_not_in_of_no_values`
- `companies/company_error/text_cut_at_a_single_position`
- `companies/company_error/text_cut_to_the_position_it_starts_at`
- `companies/company_error/when_with_a_branch_that_is_a_list`
- `places/places_person/a_filter_reading_through_another_navigation_and_a_column_of_the_person_is_refused`

## A date given to a navigation is written as a filter on a property named processing_time (34, translation)

`accounts(processing_time=...)` becomes `$x.accounts->filter(e|$e.processing_time == '...')`. The class has no such property, and Legend says the milestoned property needs its date (or that it can't find the property). The date belongs in the arguments of the property, as `accounts(%2024-09-01T12:00:00)`.

- `finance/account_position_exists/a_step_with_its_own_processing_time_uses_it_inside_the_sub_select`
- `finance/branch/a_navigation_at_another_time_is_another_join`
- `finance/branch/a_navigation_given_other_arguments_is_another_join`
- `finance/branch/a_sort_of_the_step_the_filter_reads_is_the_same_join`
- `finance/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given`
- `finance/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time`
- `finance/branch/the_same_dated_navigation_written_twice_is_one_join`
- `finance/branch/the_same_path_of_two_steps_written_twice_is_the_same_joins`
- `finance/branch/the_second_step_given_another_time_is_another_join`
- `finance/branch/the_second_step_given_its_own_time_written_twice_is_one_join`
- `finance/branch_exists/exists_and_not_exists_on_one_step_cover_every_row_once`
- `finance/branch_exists/exists_to_many_counts_a_row_once`
- `finance/branch_exists/exists_to_many_is_one_row_however_many_rows_match`
- `finance/branch_exists/not_exists_to_many_is_a_row_with_no_match`
- `finance/branch_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match`
- `finance/branch_exists/the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given`
- `finance/desk_exists/a_step_given_a_value_filters_inside_the_sub_select`
- `finance/desk_exists/a_step_given_a_value_that_matches_no_current_row_is_no_row`
- `finance/desk_exists/exists_to_many_is_one_row_however_many_rows_match`
- `finance/desk_exists/not_exists_to_many_is_a_row_with_no_match`
- `finance/desk_exists/not_exists_with_a_step_given_a_value`
- `finance/desk_exists/the_step_is_milestoned_inside_the_sub_select`
- `finance/position_desk_exists/exists_to_many_through_to_one_steps_is_one_row_per_position`
- `finance/trade_navigation_date/navigation_given_its_own_processing_time_uses_it`
- `finance/trade_navigation_date/navigation_time_given_as_a_datetime`
- `finance/trade_navigation_date/sibling_navigation_keeps_the_querys_time`
- `finance/trade_to_many_exists/exists_to_many_through_to_one_steps_is_one_row_per_trade`
- `joins_through_tables/joins_through_tables_employee/without_a_date_every_citizenship_is_read`
- `processing_snapshot/processing_snapshot_position/a_navigation_given_another_time_reads_the_snapshot_of_that_time`
- `processing_snapshot/processing_snapshot_position/a_navigation_is_read_at_the_time_it_is_given`
- `tpch_bih/tpch_bih_lineitem/Q9`
- `tpch_bih/tpch_bih_partsupp/B5_1`
- `tpch_bih/tpch_bih_partsupp/B5_2`
- `tpch_bih/tpch_bih_supplier/Q15`

## A milestoned property read with no date inside an exists or a filter (12, translation)

Legend says `No-Arg milestoned property`: the property is read with no date in a place that needs one (an `exists`, or a filter of the step).

- `finance/account/a_navigation_is_filtered_by_a_decimal`
- `finance/account/a_navigation_is_filtered_by_a_decimal_of_sixteen_digits`
- `finance/account/a_navigation_is_filtered_by_a_decimal_that_no_measure_has`
- `finance/account/a_value_is_read_through_a_navigation_filtered_by_a_decimal`
- `finance/account_position_exists/a_step_given_a_value_filters_inside_the_sub_select`
- `finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_counts_a_row_once`
- `finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_is_one_row`
- `finance/account_position_exists/exists_to_many_counts_a_row_once`
- `finance/account_position_exists/exists_to_many_is_one_row_however_many_rows_match`
- `finance/account_position_exists/not_exists_to_many_is_a_row_with_no_match`
- `finance/account_position_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match`
- `finance/account_position_exists/two_to_many_steps_do_not_multiply_each_other`

## A milestoning column with a mixed-case name does not exist on PostgreSQL (18, harness)

The PostgreSQL schema of this project makes `"snapshotDate"` and `"DATE"` with quotes, so the names keep their case, and Legend writes the milestoning column unquoted (`root.snapshotdate`), which PostgreSQL reads as lower case. The specs' own DDL has no quotes, so PostgreSQL folds the names to lower case there.

- `finance/account_position_exists/a_step_with_a_business_date_with_no_position_is_no_row`
- `finance/account_position_exists/a_step_with_its_own_business_date_uses_it_inside_the_sub_select`
- `finance/contractual_position/position_jan15_before_update`
- `finance/contractual_position/position_jan15_current`
- `finance/contractual_position/position_jan16_current`
- `finance/financial_measure/a_value_with_16_digits_is_exact`
- `finance/financial_measure/measure_on_jan15_before_update`
- `finance/financial_measure/measure_on_jan15_current`
- `finance/financial_measure/the_measure_of_each_account`
- `milestoned_union/milestoned_union_order/a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row`
- `milestoned_union/milestoned_union_order/a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read`
- `milestoned_union/milestoned_union_order/a_milestoned_step_that_is_only_filtered_is_one_join`
- `milestoned_union/milestoned_union_order/a_milestoned_step_that_is_only_read_is_one_join`
- `milestoned_union/milestoned_union_order/every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter`
- `milestoned_union/milestoned_union_order/the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns`
- `milestoned_union/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join`
- `milestoned_union/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join_when_the_column_is_the_condition`
- `milestoned_union/milestoned_union_order/the_same_path_of_two_steps_written_twice_is_the_same_joins`

## A property that can be missing (or is to-many) is given to a function that takes exactly one value (76, translation)

Pure's `length`, `toUpper`, `adjust`, `dayOfMonth`, `and`, `or` and the comparisons take a `[1]`: the property is `[0..1]` (or `[*]` through an association), so Legend finds no such function. The Pure that we write would need `->toOne()` (or a `->at(0)`), which the finder does not say, because a missing value is false or missing in SQL.

- `companies/company/concat_a_function_of_a_column`
- `companies/company/concat_columns_and_text`
- `companies/company/concat_two_columns_with_nothing_between`
- `companies/company/filter_comparing_two_expressions`
- `companies/company/filter_on_joined_text`
- `companies/company/if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails`
- `companies/company/sort_by_a_concat_descending`
- `companies_missing_category/companies_missing_category/every_kind_of_condition_on_a_missing_value_is_false_as_a_column`
- `companies_missing_category/companies_missing_category/greater_than_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/greater_than_or_equal_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/is_not_in_on_a_function_matches_a_missing_value`
- `companies_missing_category/companies_missing_category/less_than_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/less_than_or_equal_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/not_equal_on_a_function_matches_a_missing_value`
- `companies_missing_category/companies_missing_category/not_equal_on_an_expression_matches_a_missing_value`
- `companies_missing_category/companies_missing_category/not_over_an_ordering_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value`
- `companies_missing_category/companies_missing_category/ordering_two_expressions_does_not_match_a_missing_value`
- `companies_scalar/companies_string_scalar/a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is`
- `companies_scalar/companies_string_scalar/upper_and_lower_of_non_ascii_letters`
- `finance/trade/filter_on_a_moved_datetime`
- `finance/trade/filter_on_the_first_day_of_the_month`
- `finance/trade/interval_against_a_datetime`
- `finance/trade/interval_between_two_datetimes`
- `finance/trade/interval_smallest`
- `finance/trade/valid_from_add_days`
- `finance/trade/valid_from_add_hours`
- `finance/trade/valid_from_add_minutes`
- `finance/trade/valid_from_add_months`
- `finance/trade/valid_from_add_seconds`
- `finance/trade/valid_from_add_timedelta`
- `finance/trade/valid_from_add_timedelta_days`
- `finance/trade/valid_from_add_timedelta_minutes`
- `finance/trade/valid_from_add_timedelta_seconds`
- `finance/trade/valid_from_add_years`
- `finance/trade/valid_from_day`
- `finance/trade/valid_from_day_of_week`
- `finance/trade/valid_from_hour`
- `finance/trade/valid_from_minute`
- `finance/trade/valid_from_quarter`
- `finance/trade/valid_from_second`
- `finance/trade/valid_from_sub_timedelta`
- `finance/trade/valid_from_subtract_days`
- `finance/trade/valid_from_subtract_hours`
- `finance/trade/valid_from_subtract_minutes`
- `finance/trade/valid_from_subtract_months`
- `finance/trade/valid_from_subtract_seconds`
- `finance/trade/valid_from_subtract_years`
- `orgchart/employee_login/the_employees_who_logged_in_during_february_2024`
- `orgchart/level/a_difference_of_a_difference_takes_its_brackets_where_they_are`
- `orgchart/level/a_product_inside_a_sum_needs_no_brackets`
- `orgchart/level/a_sum_inside_a_product_needs_brackets`
- `orgchart/level/sorted_by_an_arithmetic_expression`
- `orgchart/login_event/sorted_by_an_interval`
- `orgchart/orgchart/an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing`
- `orgchart/orgchart/concat_with_a_missing_part_is_missing`
- `orgchart/orgchart/filter_on_a_function_of_a_related_column`
- `orgchart/orgchart_aggregate/an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression`
- `orgchart/review/a_double_column_is_greater_than_an_expression_of_another`
- `orgchart/review/either_of_two_boolean_columns_is_true`
- `orgchart/review/two_boolean_columns_are_both_true`
- `orgchart/salary/a_decimal_column_is_greater_than_an_expression_of_another`
- `orgchart/salary/an_expression_of_a_decimal_column_is_less_than_another_column`
- `people_denormalised/person_denormalised/filter_on_a_nested_embedded_property`
- `people_denormalised/person_denormalised/group_by_an_embedded_property`
- `places/places_person/the_same_condition_in_the_query_drops_the_person_with_no_location`
- `tpch_bih/tpch_bih_customer/Q10`
- `tpch_bih/tpch_bih_order/R5`
- `tpch_bih/tpch_bih_partsupp/B5_10`
- `tpch_bih/tpch_bih_partsupp/B5_11`
- `tpch_bih/tpch_bih_partsupp/B5_3`
- `tpch_bih/tpch_bih_partsupp/B5_4`
- `tpch_bih/tpch_bih_partsupp/B5_5`
- `tpch_bih/tpch_bih_partsupp/B5_8`
- `tpch_bih/tpch_bih_partsupp/B5_9`
- `tpch_bih/tpch_bih_partsupp/R7`

## A function is applied to a column of another type in the Pure that we write (1, translation)

`length(Integer)`: the finder applies `length` to the text column that the step before renamed, and the Pure names the numeric column of the result.

- `orgchart/orgchart/a_select_of_the_columns_of_a_result_is_in_its_select`

## Pure has no such function for these types (10, legend)

`mod` of a float, `*` of a string, `round` of an integer to the tens, `microsecond`, a `minus` of a datetime, an `over()` with no order, a `lessThan` of a float and an integer.

- `companies/companies_constant/text_constant_length_and_pieces`
- `companies/companies_constant/the_microsecond_of_a_datetime_constant`
- `companies_missing_category/companies_missing_category_window/qcut_and_shift_with_no_order_go_by_the_column`
- `companies_scalar/companies_string_scalar/mul_operator`
- `finance_numeric/trade_numeric/mod_operator`
- `finance_numeric/trade_numeric/mod_price_by_10`
- `finance_numeric/trade_numeric/trigonometric_and_exponential_functions`
- `orgchart/login_event/the_microsecond_of_a_datetime_column`
- `orgchart/orgchart/round_of_an_integer_to_the_tens`
- `tpch_bih/tpch_bih_partsupp/R4`

## all() and any() of a column (`forAll`) have no SQL in Legend (4, legend)

The relational SQL generator has no `forAll` in its function registry.

- `companies/company/all_and_any_of_a_condition_per_group`
- `companies_missing_category/companies_missing_category/all_and_any_leave_out_a_missing_value`
- `companies_missing_category/companies_missing_category/all_and_any_of_a_group_of_only_missing_values_are_the_identity`
- `companies_missing_category/companies_missing_category/all_and_any_of_no_rows_are_the_identity`

## A filter on a window function (QUALIFY) is not supported (3, legend)

Legend says `QUALIFY grammar is not supported`.

- `finance_group_by/trade_group_by/chain_window_then_filter_on_it`
- `tpch_bih/tpch_bih_lineitem/Q17`
- `tpch_bih/tpch_bih_partsupp/Q2`

## allVersionsInRange is not supported for this table (5, legend)

The date and processing ranges (`find_for_date_range`, `find_for_processing_range`).

- `business_range/business_range_rate/every_version_overlapping_a_range`
- `business_range/business_range_rate/the_range_can_be_filtered_on`
- `business_range/business_range_rate/the_range_of_a_version_is_read_from_its_columns`
- `processing_snapshot/processing_snapshot_quote/a_range_leaves_out_rows_taken_after_it`
- `processing_snapshot/processing_snapshot_quote/every_row_taken_in_a_range_of_times`

## Legend fails in its milestoning code on a bitemporal query (12, legend)

`milestoning.pure line 1106`: `The system is trying to get an element at offset 1 where the collection is of size 1`.

- `tpch_bih/tpch_bih_customer/K2_sys`
- `tpch_bih/tpch_bih_customer/K3_sys`
- `tpch_bih/tpch_bih_customer/K4_sys`
- `tpch_bih/tpch_bih_customer/K5_app`
- `tpch_bih/tpch_bih_customer/K5_sys`
- `tpch_bih/tpch_bih_customer/K6_sys`
- `tpch_bih/tpch_bih_order/K1_sys`
- `tpch_bih/tpch_bih_order/T6_app`
- `tpch_bih/tpch_bih_order/T6_sys`
- `tpch_bih/tpch_bih_order/T9`
- `tpch_bih/tpch_bih_partsupp/B5_6`
- `tpch_bih/tpch_bih_partsupp/B5_7`

## TPC-H Q22: no rows on DuckDB, a division by zero on PostgreSQL (1, unexplained)

Not looked at yet. The query counts and sums the customers whose balance is above the average balance of a subquery.

- `tpch_bih/tpch_bih_customer/Q22`

## Legend's SQL fails on an interval (a datetime minus a datetime, compared or tested) (12, legend)

`postgresExtension.pure`: offset -1 in a collection of 8, for an interval in a `when`; `duckdbExtension.pure`: `Cannot cast a collection`; and `trunc(interval)` for the difference of datetimes, which PostgreSQL has no function for.

- `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959`
- `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000`
- `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900`
- `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000`
- `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000`
- `finance/trade/filter_on_a_difference`
- `finance/trade/interval_compared_with_a_timedelta`
- `finance/trade/interval_compared_with_a_timedelta_that_none_exceeds`
- `orgchart/login_event/an_interval_in_a_when`
- `orgchart/login_event/an_interval_is_compared_with_a_timedelta_of_microseconds`
- `orgchart/login_event/an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta`
- `orgchart/login_event/the_difference_between_a_datetime_column_and_a_datetime`

## A to-many aggregate needs a primary key on the table (2, legend)

Legend says there is no primary key defined on the table `employees`; the spec is for a table with no key.

- `orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee`
- `orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns`

## A sort or a join of a to-many property inside an aggregate (2, legend)

`'sort' on a to-many relational property is not supported`, and `dyna function [sort] is not registered`.

- `finance_group_by/trade_group_by/chain_reads_joined_text_and_boolean_aggregates_by_their_types`
- `orgchart/orgchart_aggregate/join_of_the_joined_names_of_the_reports`

## ->at(...) is supported only after a to-many property (3, legend)

Date parts of a constant (`constant(date(...)).quarter()`), written with an enumeration.

- `companies/companies_constant/date_constant_parts`
- `companies/companies_constant/datetime_constant_parts`
- `orgchart/orgchart_date/quarter_extract`

## A boolean or a literal in a view or a join is not handled by Legend's grammar or SQL (8, legend)

`unhandled type for value ... Literal`, `Unexpected token 'true'` where the database view has a boolean, and `TableAliasColumn cannot be cast to Operation` for a join on a bare boolean.

- `finance_group_by/trade_group_by/join_on_a_bare_boolean`
- `sql_queries/sql_queries_firm_size/a_count_of_a_column_and_a_count_of_its_distinct_values`
- `sql_queries/sql_queries_firm_size/a_filter_on_a_boolean_that_the_query_computes`
- `sql_queries/sql_queries_firm_size/a_filter_on_a_decimal_that_the_query_computes`
- `sql_queries/sql_queries_firm_size/a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals`
- `sql_queries/sql_queries_tag/a_filter_on_the_expression`
- `sql_queries/sql_queries_tag/a_property_that_is_an_expression_of_the_querys_columns`
- `sql_queries/sql_queries_tag/properties_that_are_a_negative_literal_a_concat_a_trim_and_a_case_of_or_and_not_in`

## Legend writes SQL that PostgreSQL cannot parse (6, legend)

A comparison inside a comparison is written with no brackets (`approved = rating > 2.0`), and a boolean column that is a condition, a negative interval and a `when` of an `exists` give syntax errors.

- `finance_group_by/trade_group_by/when_of_an_exists`
- `finance_numeric/trade_numeric/a_condition_on_a_double_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list`
- `orgchart/login_event/a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way`
- `orgchart/orgchart/a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select`
- `orgchart/orgchart_date/a_condition_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list`
- `orgchart/review/a_boolean_column_is_equal_to_a_comparison`

## Legend's SQL makes PostgreSQL stop: a negative substring length and a division by zero (1, legend)

`division by zero` in the order PostgreSQL evaluates a condition, and `negative substring length` for `right(0)`.

- `companies_scalar/companies_string_scalar/a_result_of_no_characters_is_the_empty_string`

## A window function partitions or orders by a column that the query does not give (21, translation)

`rank(partition_by=[category])`, `shift`, `qcut`, `first`, `last` and the running aggregates: Pure's `extend` over a window reads columns of the relation, and `category` was not projected (Legend says `The column 'Category' can't be found in the relation (Id:Integer[1])`). The translation would project the column first and select the columns after.

- `companies/company/aggregate_over_a_window_keeps_every_row`
- `companies/company/rank_dense_with_partition_by_category`
- `companies_missing_category/companies_missing_category_window/a_running_count_does_not_count_a_missing_value`
- `companies_missing_category/companies_missing_category_window/a_running_maximum_and_minimum_of_a_string_in_a_partition`
- `companies_missing_category/companies_missing_category_window/a_window_function_is_given_its_window_with_over`
- `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_go_by_the_column`
- `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_in_a_partition`
- `companies_missing_category/companies_missing_category_window/qcut_two_buckets_in_each_partition`
- `companies_missing_category/companies_missing_category_window/qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket`
- `companies_missing_category/companies_missing_category_window/rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest`
- `companies_missing_category/companies_missing_category_window/shift_by_nothing_is_the_row_itself`
- `companies_missing_category/companies_missing_category_window/shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start`
- `embedded/embedded_trade/partition_by_embedded_account_name_elides_join`
- `embedded/embedded_trade/partition_by_mixed_with_account_id_forces_real_join`
- `embedded/embedded_trade/partition_by_two_hop_embedded_branch_city_elides_both_joins`
- `finance/trade_window/a_running_minimum_of_an_interval`
- `finance_group_by/trade_group_by_window/a_running_all_and_any_of_booleans_in_each_account`
- `finance_group_by/trade_group_by_window/a_running_average_minimum_maximum_and_count_in_each_account`
- `finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price`
- `finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price_descending`
- `finance_group_by/trade_group_by_window/rows_that_tie_in_the_ordering_have_the_same_running_sum`

## A step over a result reads a column that the step before it no longer has (14, translation)

`group_by(...).aggregate(...)`, `join`, `extend` and `select` of a result: the Pure that we write for the later step names a column (`price`, `account`, `employeeName`) that the aggregate or the join has already dropped from the relation. The translation of a chain keeps the columns of the first step, where Pure's relation has only the last step's.

- `finance_group_by/trade_group_by/a_join_then_filter_group_and_order`
- `finance_group_by/trade_group_by/chain_aggregate_the_whole_relation`
- `finance_group_by/trade_group_by/chain_group_by_a_column_and_aggregate`
- `finance_group_by/trade_group_by/chain_group_by_an_expression_with_a_name`
- `finance_group_by/trade_group_by/join_inner_on_a_column_of_each`
- `finance_group_by/trade_group_by/join_of_a_join_then_a_filter_on_the_right_side`
- `orgchart/orgchart/a_column_renamed_by_extend_and_select_is_in_one_select`
- `orgchart/orgchart/a_filter_on_an_aggregate_is_over_the_select_that_made_it`
- `orgchart/orgchart/an_aggregate_of_a_filtered_result_is_in_one_select`
- `tpch_bih/tpch_bih_lineitem/Q21`
- `tpch_bih/tpch_bih_order/R3a`
- `tpch_bih/tpch_bih_order/R3b`
- `tpch_bih/tpch_bih_order/T4_app`
- `tpch_bih/tpch_bih_order/T4_sys`

## An order_by of a column that the query does not give, after another order_by (3, translation)

`order_by(symbol).order_by(account().name())`: the second sort is by a column of a join that the query does not project, and the translation does not project it before the sort.

- `embedded/embedded_trade/order_by_embedded_account_name_elides_join`
- `orgchart/orgchart/chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts`
- `tpch_bih/tpch_bih_lineitem/Q7`

## The columns come in another order (1, legend)

Legend writes an aggregate's columns after the others.

- `tpch_bih/tpch_bih_lineitem/Q3`

## A missing value sorts last, where the finder sorts it first (15, semantics)

Legend writes no `NULLS FIRST`/`NULLS LAST`, so a missing value is where the database puts it. The rows are the same, in another order.

- `companies_missing_category/companies_missing_category/a_missing_value_sorts_first_when_ascending`
- `companies_missing_category/companies_missing_category/a_missing_value_sorts_last_when_descending`
- `companies_missing_category/companies_missing_category/a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes`
- `finance_group_by/trade_group_by/join_full_keeps_the_rows_of_both_that_find_no_match`
- `join_conditions/join_conditions_person/a_condition_on_one_hop_of_a_property_mapped_through_another_table`
- `orgchart/orgchart_aggregate/a_constant_beside_an_aggregate_is_not_grouped`
- `orgchart/orgchart_aggregate/a_window_function_beside_an_aggregate_is_not_grouped`
- `orgchart/orgchart_aggregate/aggregate_over_a_to_one_association_groups_by_the_plain_columns`
- `orgchart/orgchart_aggregate/an_aggregate_of_the_reports_beside_an_aggregate_of_an_aggregate_of_them`
- `orgchart/orgchart_aggregate/average_of_the_counts_of_the_reports_by_manager`
- `orgchart/orgchart_aggregate/explicit_group_by_is_used_as_given`
- `orgchart/orgchart_aggregate/percentile_of_the_sums_of_the_reports_ids_by_manager`
- `orgchart/orgchart_aggregate/sum_of_the_sums_of_the_reports_ids_by_manager`
- `orgchart/orgchart_aggregate/the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text`
- `orgchart/orgchart_aggregate_statistics/count_and_deviation_of_the_sums_of_the_reports_ids_by_manager`

## A date comes back as a datetime (21, semantics)

`adjust`, `firstDayOfWeek` and the like return a DateTime in Pure, so the date has `00:00:00.0`.

- `companies/companies_constant/date_constant_first_day_of_a_period`
- `companies/companies_constant/date_constant_moved`
- `orgchart/login_event/first_day_of_the_week_month_quarter_and_year_of_a_datetime_column`
- `orgchart/orgchart_date/add_days_ten`
- `orgchart/orgchart_date/add_months_one`
- `orgchart/orgchart_date/add_months_takes_the_last_day_of_a_short_month`
- `orgchart/orgchart_date/add_months_to_the_last_day_of_a_month_keeps_the_day`
- `orgchart/orgchart_date/add_timedelta_days`
- `orgchart/orgchart_date/add_weeks`
- `orgchart/orgchart_date/add_years_one`
- `orgchart/orgchart_date/add_years_to_the_last_day_of_february_keeps_the_day`
- `orgchart/orgchart_date/first_day_of_month`
- `orgchart/orgchart_date/first_day_of_quarter`
- `orgchart/orgchart_date/first_day_of_week`
- `orgchart/orgchart_date/first_day_of_year`
- `orgchart/orgchart_date/sub_timedelta_days`
- `orgchart/orgchart_date/subtract_days_five`
- `orgchart/orgchart_date/subtract_months_one`
- `orgchart/orgchart_date/subtract_months_takes_the_last_day_of_a_short_month`
- `orgchart/orgchart_date/subtract_weeks`
- `orgchart/orgchart_date/subtract_years_one`

## A comparison with a missing value is missing in Legend, false in the finder (8, semantics)

SQL's three-valued logic: `NULL = 'Alice'` is NULL, and the finder says false. The cells that differ are `true`/`false` against an empty cell.

- `companies_missing_category/companies_missing_category/an_equality_and_an_inequality_of_a_missing_value_are_columns`
- `orgchart/level/two_integer_columns_compared`
- `orgchart/level/two_integer_columns_compared_as_they_were`
- `orgchart/login_event/two_datetime_columns_compared`
- `orgchart/orgchart/a_comparison_with_a_missing_value_is_false`
- `orgchart/review/two_date_columns_compared`
- `orgchart/review/two_double_columns_compared`
- `orgchart/salary/two_decimal_columns_compared`

## A negation over a comparison with a missing value keeps or drops the row the other way (3, semantics)

`~(x > 1)` and `~starts_with(...)` of a missing value: the finder keeps the rows by the rule that a missing value fails every test, Legend by SQL's NOT of NULL.

- `companies_missing_category/companies_missing_category/not_over_an_and_is_pushed_in_to_each_side`
- `companies_missing_category/companies_missing_category/not_over_like_does_not_match_a_missing_value`
- `orgchart/orgchart/not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value`

## A `%`, `_` or `\` in the text of contains, starts_with or ends_with is a pattern character in Legend (2, semantics)

The finder escapes them (a `%` is a percent, a backslash is a backslash). Legend's `contains`/`startsWith`/`endsWith` write a LIKE with no escape of its own: on DuckDB `contains('50%')` finds nothing, and on PostgreSQL, where a backslash is the escape of LIKE, it is `contains('\')` that differs.

- `companies_scalar/companies_string_scalar/contains_a_backslash_matches_the_backslash`
- `companies_scalar/companies_string_scalar/starts_with_a_backslash_after_a_word`

## A concatenation with a quote in a part (1, semantics)

Legend writes the quote with no escape; the rows differ where the name has an apostrophe.

- `companies_scalar/companies_string_scalar/a_concatenation_with_a_quote_in_a_part`

## The hour, minute and second of a datetime come back as decimals, and the second keeps its fraction (1, semantics)

`EXTRACT` gives a numeric on PostgreSQL (`23.0`), and the second of `23:59:59.5` is `59.5`, where the finder gives the whole second.

- `orgchart/login_event/the_hour_minute_and_second_of_a_datetime_column`

## A difference of datetimes comes back as a PostgreSQL interval, not a number (4, legend)

`diff_days`, `diff_seconds` and the like give `0 years 0 mons 31 days 0 hours ...` where the spec expects the number of days or seconds.

- `companies/companies_constant/datetime_constant_difference`
- `finance/trade/valid_from_diff_days`
- `orgchart/login_event/the_difference_between_two_datetime_columns`
- `orgchart/login_event/the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime`

## The day of the week is numbered from Sunday in Legend; the finder numbers Monday 1 to Sunday 7 (2, semantics)

The finder numbers the days as ISO does. Legend's `dayOfWeekNumber` follows the database: Sunday is 1 on DuckDB (so Saturday is 7) and 0 on PostgreSQL.

- `orgchart/login_event/the_day_of_the_year_the_day_of_the_week_and_its_name_of_a_datetime_column`
- `orgchart/orgchart_date/the_number_of_each_day_of_the_week_is_the_iso_number`

## A difference of two dates counts the whole units elapsed in Legend, the boundaries crossed in the finder (6, semantics)

`2023-12-31` to `2024-01-01` is one year, one month and one day apart by the boundaries crossed, and no whole unit has elapsed; Legend counts the units elapsed. The day of the year, the first day of a period and `add_months` are the same family of date arithmetic.

- `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2023-12-31_to_2024-01-01`
- `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-11_to_2024-03-10`
- `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-04-01`
- `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2025-01-06_to_2025-01-05`
- `orgchart/login_event/the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number`
- `orgchart/review/the_difference_between_two_date_columns`

## round() of a half is away from zero in Legend, to the even number in the finder (2, semantics)

`round(2.5)` is 3 in Legend and 2 in the finder; `round(0.5)` is 1 and 0.

- `companies/companies_constant/round_of_a_decimal_halfway_rounds_to_the_even_number`
- `companies/companies_constant/round_of_a_value_halfway_rounds_to_the_even_number`

## mod of a negative number takes the sign of the dividend in Legend; the finder never gives a negative (1, semantics)

`-7 mod 3` is -1 in Legend and 2 in the finder (the open decision about `mod`).

- `orgchart/orgchart/mod_of_integers_of_each_sign_is_never_negative`

## A row with no end date (NULL) is open-ended to the finder and is not matched by Legend (20, semantics)

Legend's milestoning wants an infinity date in the end column, as its stereotype says; the finder reads a NULL end as open.

- `bitemporal_infinity/bitemporal_infinity_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`
- `bitemporal_infinity/bitemporal_infinity_quote/a_row_with_a_null_business_end_applies_to_any_later_date`
- `bitemporal_infinity/bitemporal_infinity_quote/only_the_axis_with_no_infinity_accepts_a_null_end`
- `business_range/business_range_rate/a_later_date_gets_the_later_version`
- `business_range/business_range_rate/a_null_end_is_open_ended`
- `business_range/business_range_rate/the_end_date_is_not_in_the_range`
- `null_end_milestoning/null_end_price/aapl_active_at_future_date`
- `null_end_milestoning/null_end_price/all_three_active_before_expiry`
- `null_end_milestoning/null_end_price/null_end_rows_active_at_2024`
- `schema_milestoning/schema_milestoning_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`
- `schema_milestoning/schema_milestoning_quote/a_row_whose_business_range_has_ended_is_left_out`
- `schema_milestoning/schema_milestoning_quote/a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme`
- `schema_milestoning/schema_milestoning_rate/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`
- `schema_milestoning/schema_milestoning_rate/a_row_whose_business_range_has_ended_is_left_out`
- `schema_milestoning/schema_milestoning_rate/a_table_of_a_schema_with_no_scheme_reads_the_data_stores`
- `sql_queries/sql_queries_holder/a_join_to_a_milestoned_query_is_given_the_date_of_the_step`
- `sql_queries/sql_queries_rate/a_date_after_every_range_ended_finds_only_the_open_one`
- `sql_queries/sql_queries_rate/a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date`
- `table_milestoning/table_milestoning_quote/a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date`
- `table_milestoning/table_milestoning_quote/a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is`
