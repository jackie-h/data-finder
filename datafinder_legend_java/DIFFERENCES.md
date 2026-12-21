# Where the specs and Legend differ

Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on PostgreSQL in a container), and its columns and rows are compared with the CSV of the spec. A failure is a difference, left as it is: the generator does not work around what Legend refuses.

- passed: 266
- different: 213
- not translated (ignored): 49

## Legend sorts by a column of the result only: the query sorts by a column that it does not give (48)

### `companies/company/a_comparison_as_a_column`

    f.find_all([f.name(), f.category().eq("Technology")]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies/company/a_condition_as_a_column_next_to_a_filter`

    f.find_all([f.name(), (f.id_() > 3)], f.category().eq("Finance")).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies_missing_category/companies_missing_category/a_condition_is_a_column`

    f.find_all([(f.id_() > 3).alias("big")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (big:Boolean[1])

### `places/places_person/a_filter_reading_through_another_navigation_beside_a_filter_of_its_own`

    f.find_all([f.name(), (v1 := f.locations().filter(lambda each: each.region().name().eq("East"))).place().alias("east_place"), (v2 := f.locations().filter(lambda each: (each.visits() > 3))).place().alias("busy_place")]).order_by(f.name().ascending(), v1.place().ascending(), v2.place().ascending())

Legend: The column 'Locations Place' can't be found in the relation (Name:String[1], east_place:String, busy_place:String)

### `companies/company/a_limit_then_distinct_removes_repeats_from_the_rows_taken`

    (v1 := f.find_all([f.category()]).order_by(f.category().ascending()).limit(3).distinct()).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/a_membership_test_as_a_column`

    f.find_all([f.id_().is_in([1, 3])]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Expression:Boolean[1])

### `companies_missing_category/companies_missing_category/a_missing_value_sorts_first_when_ascending`

    f.find_all([f.id_()]).order_by(f.category().ascending(), f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category/a_missing_value_sorts_last_when_descending`

    f.find_all([f.id_()]).order_by(f.category().descending(), f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/a_null_check_as_a_column`

    f.find_all([f.name().is_none()]).order_by(f.id_().ascending()).limit(2)

Legend: The column 'Id' can't be found in the relation (Expression:Boolean[1])

### `companies_missing_category/companies_missing_category_window/a_running_count_does_not_count_a_missing_value`

    f.find_all([f.id_(), f.name().count().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("named")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/a_running_maximum_and_minimum_of_a_string_in_a_partition`

    f.find_all([f.id_(), f.name().max().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("latest"), f.name().min().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("earliest")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/a_text_function_of_a_text_function`

    f.find_all([f.name().upper().replace("ACME", "X")]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Replace Upper Name:String[1])

### `companies_missing_category/companies_missing_category_window/a_window_function_is_given_its_window_with_over`

    f.find_all([f.id_(), f.id_().rank().over(partition_by=[f.category()], order_by=[f.id_().descending()]).alias("rank_in_category"), f.id_().shift(1).over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before_in_category")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/aggregate_over_a_window_keeps_every_row`

    f.find_all([f.id_(), f.id_().max().over(partition_by=[f.category()])]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/alias_names_a_function_of_a_column`

    f.find_all([f.name().upper().alias("Loud")]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Loud:String[1])

### `companies/company/an_offset_then_distinct_removes_repeats_from_the_rows_left`

    (v1 := f.find_all([f.category()]).order_by(f.category().ascending()).offset(1).distinct()).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/concat_text_before_a_column`

    f.find_all([("Company: " + f.name())]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Expression:String[1])

### `companies/company/concatenate_a_result_with_its_own_order_and_limit`

    (v1 := f.find_all([f.id_()]).order_by(f.id_().descending()).limit(2).concatenate(f.find_all([f.id_()], f.id_().eq(1)), all=True)).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_all_keeps_the_duplicate_rows`

    (v1 := f.find_all([f.category()], (f.id_() < 3)).concatenate(f.find_all([f.category()], (f.id_() > 2)), all=True)).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/concatenate_all_then_concatenate_removes_the_repeats_of_both`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], ((f.id_() > 1) & (f.id_() < 4))), all=True).concatenate(f.find_all([f.id_()], f.id_().eq(3)))).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_more_than_two_results`

    (v1 := f.find_all([f.id_()], f.id_().eq(1)).concatenate(f.find_all([f.id_()], f.id_().eq(2)), all=True).concatenate(f.find_all([f.id_()], f.id_().eq(3)), all=True)).order_by(v1["id"].descending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_removes_the_duplicate_rows`

    (v1 := f.find_all([f.category()], (f.id_() < 3)).concatenate(f.find_all([f.category()], (f.id_() > 2)))).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/concatenate_then_drop_then_take_and_drop_again`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).offset(1).limit(3).offset(1)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_offset_and_limit`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).offset(1).limit(3)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_drop`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).limit(4).offset(1)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_slice`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).limit(4).slice(1, 3)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_sort`

    (v1 := (v2 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v2["id"].descending()).limit(3)).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_go_by_the_column`

    f.find_all([f.id_(), f.id_().first().alias("id_first"), f.id_().last().alias("id_last"), f.name().first().alias("name_first"), f.name().last().alias("name_last")]).order_by(f.id_().ascending())

Legend: The column 'Name' can't be found in the relation (Id:Integer[1], id_first:Integer, id_last:Integer)

### `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_in_a_partition`

    f.find_all([f.id_(), f.name().first(partition_by=[f.category()]).alias("name_first"), f.name().last(partition_by=[f.category()]).alias("name_last")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/if_as_a_filter_keeps_the_rows_where_it_is_true`

    f.find_all([f.name()], when(f.category().eq("Technology")).then(True).otherwise(False)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row`

    f.find_all([f.name()], when(f.name().starts_with("Acme")).then((f.id_() > 1)).otherwise((f.id_() > 3))).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_as_a_filter_with_the_values_the_other_way_round`

    f.find_all([f.name()], when(f.category().eq("Technology")).then(False).otherwise(True)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_chooses_between_two_values`

    f.find_all([f.name(), when(f.category().eq("Technology")).then("tech").otherwise("other")]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:String[1])

### `companies/company/if_nests_for_several_cases`

    f.find_all([when((f.id_() < 2)).then("low").when((f.id_() < 4)).then("mid").otherwise("high")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String[1])

### `companies/company/if_with_a_combined_condition`

    f.find_all([when(f.category().eq("Technology").or_(f.id_().eq(5))).then("yes").otherwise("no")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String[1])

### `companies/company/if_with_columns_as_the_values`

    f.find_all([when((f.id_() > 3)).then(f.name()).otherwise(f.category())]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String)

### `companies/company/if_with_numbers_as_the_values`

    f.find_all([when(f.name().starts_with("Acme")).then(1).otherwise(0)]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:Integer[1])

### `companies/company/if_without_otherwise_is_missing_where_the_condition_fails`

    f.find_all([when(f.category().eq("Finance")).then("F")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String)

### `companies_missing_category/companies_missing_category_window/qcut_two_buckets_in_each_partition`

    f.find_all([f.id_(), f.id_().qcut(2, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("half")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket`

    f.find_all([f.id_(), f.id_().qcut(4, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("quarter")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/rank_dense_with_partition_by_category`

    f.find_all([f.id_(), f.id_().rank(method="dense", partition_by=[f.category()], order_by=[f.id_().ascending()])]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest`

    f.find_all([f.id_(), f.id_().rank().alias("id_up"), f.id_().rank(ascending=False).alias("id_down"), f.category().rank().alias("category_up"), f.category().rank(ascending=False).alias("category_down")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1], id_up:Integer[1], id_down:Integer[1])

### `companies_missing_category/companies_missing_category_window/shift_by_nothing_is_the_row_itself`

    f.find_all([f.id_(), f.name().shift(0, order_by=[f.id_().ascending()]).alias("same")]).order_by(f.id_().ascending())

Legend: The column 'Name' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start`

    f.find_all([f.id_(), f.id_().shift(1, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/slice_the_result_of_a_function`

    f.find_all([f.name().lower()[:4]]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Substring Lower Name:String[1])

### `companies/company/sort_by_a_concat_descending`

    f.find_all([f.id_()]).order_by(((f.name() + "/") + f.category()).descending())

Legend: The column 'Expression' can't be found in the relation (Id:Integer[1])

### `companies/company/sort_by_a_function_of_a_column_descending`

    f.find_all([f.id_()]).order_by(f.name().upper().descending())

Legend: The column 'Upper Name' can't be found in the relation (Id:Integer[1])

### `companies/company/text_functions_chain`

    f.find_all([f.name().upper().length()]).order_by(f.name().ascending()).limit(2)

Legend: The column 'Name' can't be found in the relation (Length Upper Name:Integer[1])

## The spec expects an error: Legend refuses the query in other words (46)

### `companies/company_error/a_column_of_a_result_that_is_not_there`

    f.find_all([f.name()])["nope"]

Legend: Error message: the spec expects the value error "No column "nope" in this result: its columns are "name"" but Legend refuses the query with "The column 'nope' can't be found in the relation (Name:String[1])"

### `companies/company_error/a_default_for_a_missing_value_that_is_a_date`

    f.find_all([f.name().fill_null(date('2020-01-01'))])

Legend: Error message: the spec expects the type error "A default for a missing value must be text, a number or a boolean" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Fill Null Name (Any)""

### `companies/company_error/a_function_of_text_joined_with_a_number`

    f.find_all([(f.name().upper() + 1)])

Legend: Error message: the spec expects the type error "Joining needs text on each side, but one side is of type whole number" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_group_by_of_functions_and_attributes`

    f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id, f.name())

Legend: Error message: the spec expects the type error "group_by takes finder attributes, or functions of a row, not both" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/a_join_condition_that_is_not_a_comparison`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: 5, how="inner")

Legend: Error message: the spec expects the type error "A join condition gives a comparison, such as a.key == b.key (combine comparisons with & and |, each in brackets)" but Legend refuses the query with "Execution error at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery_deprecated.pure line:646 column:44), "Cast exception: Integer cannot be cast to Boolean""

### `companies/company_error/a_join_condition_that_is_not_a_function`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), 5, how="inner")

Legend: Error message: the spec expects the type error "A join condition is a function of a row of each result, which gives a comparison of their columns" but Legend refuses the query with "Execution error at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery_deprecated.pure line:646 column:44), "Cast exception: Integer cannot be cast to Boolean""

### `companies/company_error/a_join_of_results_with_a_column_of_the_same_name`

    f.find_all([f.id_(), f.name()]).join(f.find_all([f.id_(), f.category()]), lambda a, b: (a.id == b.id), how="inner")

Legend: Error message: the spec expects the value error "A join needs the columns of its two sides named differently, but ['id'] are on both: name them with alias(), or extend() then select()" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/a_join_that_is_not_one_of_the_kinds`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: (a.id == b.other), how="cross")

Legend: Error message: the spec expects the value error "A join is one of ['inner', 'left', 'right', 'full'], not 'cross'" but Legend refuses the query with "Can't find enum value 'CROSS' in enumeration 'JoinKind'"

### `companies/company_error/a_negative_limit`

    f.find_all([f.name()]).limit(-1)

Legend: Error message: the spec expects the value error "A limit cannot be negative" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "Invalid type for parameter inside the take/limit function. Expected a value, found operation/function""

### `companies/company_error/a_negative_offset`

    f.find_all([f.name()]).order_by(f.id_().ascending()).offset(-1)

Legend: Error message: the spec expects the value error "An offset cannot be negative" but Legend refuses the query with "The column 'Id' can't be found in the relation (Name:String[1])"

### `companies/company_error/a_number_column_compared_with_a_text_column`

    f.find_all([f.id_()], f.id_().eq(f.name()))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = character varying

### `companies/company_error/a_number_compared_with_text`

    f.find_all([f.id_()], f.id_().eq("x"))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = text

### `companies/company_error/a_number_ordered_against_a_text_column`

    f.find_all([f.id_()], (f.id_() < f.name()))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "Can't find a match for function 'lessThan(Integer[1],String[1])'.

### `companies/company_error/a_number_plus_a_boolean`

    f.find_all([(f.id_() + True)])

Legend: Error message: the spec expects the type error "Arithmetic needs a number on each side, but one side is of type boolean" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_number_plus_text`

    f.find_all([(f.id_() + "x")])

Legend: Error message: the spec expects the type error "Arithmetic needs a number on each side, but one side is of type text" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_percentile_above_1`

    f.find_all([f.id_().percentile(1.5)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 1.5 was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value 1.5 is not between 0 and 1"

### `companies/company_error/a_percentile_below_0`

    f.find_all([f.id_().percentile(-0.1)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but -0.1 was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value -0.1 is not between 0 and 1"

### `companies/company_error/a_percentile_in_a_window`

    f.find_all([f.id_().percentile(0.5).over()])

Legend: Error message: the spec expects the value error "A percentile is worked out over a group of rows, so it cannot be given a window" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/a_percentile_of_95`

    f.find_all([f.id_().percentile(95)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 95 was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Integer[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_percentile_of_a_boolean`

    f.find_all([f.id_().percentile(True)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type boolean was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Boolean[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_percentile_of_nan`

    f.find_all([f.id_().percentile(float('nan'))])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but nan was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value NaN is not between 0 and 1"

### `companies/company_error/a_percentile_of_text`

    f.find_all([f.id_().percentile("0.5")])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type text was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],String[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_quantile_of_50`

    f.find_all([f.id_().quantile(50)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 50 was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Integer[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_query_that_selects_nothing`

    f.find_all([])

Legend: Error message: the spec expects the value error "A query must select at least one column" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/a_slice_that_ends_before_it_starts`

    f.find_all([f.name()]).slice(5, 2)

Legend: Error message: the spec expects the value error "A slice must start at 0 or later and stop at or after its start" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: LIMIT must not be negative"

### `companies/company_error/a_value_to_compare_with_that_is_a_list`

    f.find_all([f.id_()], f.name().upper().eq([1]))

Legend: Error message: the spec expects the type error "A value to compare with must be a boolean, number, text, date, datetime or interval" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: text = integer

### `companies/company_error/an_aggregate_column_named_as_its_key`

    f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id).aggregate(id=lambda r: r.name.count())

Legend: Error message: the spec expects the value error "The column 'id' is named twice in this aggregate" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/an_aggregate_column_that_is_not_an_aggregate`

    f.find_all([f.id_()]).aggregate(total=lambda r: r.id)

Legend: Error message: the spec expects the type error "The column 'total' is not an aggregate of the rows of a group (sum, count, average, min, max, ...), so it has no one value for the group" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1])"

### `companies/company_error/an_aggregate_of_no_columns`

    f.find_all([f.id_()]).aggregate()

Legend: Error message: the spec expects the value error "An aggregate needs at least one column, each an aggregate of the rows of a group (sum, count, average, min, max, ...)" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/an_exists_of_a_condition_that_is_not_a_comparison`

    f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), lambda s: 5))

Legend: Error message: the spec expects the type error "The condition of an exists gives a comparison, such as o.key == r.key (combine comparisons with & and |, each in brackets)" but Legend refuses the query with "Can't find a match for function 'exists(Relation<(other:Integer[1])>[1],LambdaFunction<{(other:Integer[1])[1]->Integer[1]}>[1])'.

### `companies/company_error/an_exists_of_a_condition_that_is_not_a_function`

    f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), 5))

Legend: Error message: the spec expects the type error "The condition of an exists is a function of a row of the other result, which gives a comparison with a column of the row being filtered" but Legend refuses the query with "Can't find a match for function 'exists(Relation<(other:Integer[1])>[1],Integer[1])'.

### `companies/company_error/an_order_by_a_column_the_result_does_not_show_after_a_limit`

    f.find_all([f.id_()]).limit(3).order_by(f.name().ascending())

Legend: Error message: the spec expects the value error "The rows after a limit or an offset are ordered by the columns of the result: ['id'] (result["name"].ascending())" but Legend refuses the query with "The column 'Name' can't be found in the relation (Id:Integer[1])"

### `companies/company_error/concatenate_of_results_with_different_columns`

    f.find_all([f.name()]).concatenate(f.find_all([f.id_()]))

Legend: Error message: the spec expects the value error "The results being concatenated need the same columns, but one has "name" and the other has "id"" but Legend refuses the query with "The two relations are incompatible and can't be concatenated (Name:String[1]) and (Id:Integer[1])"

### `companies/company_error/group_by_after_distinct`

    f.find_all([f.category()]).distinct().group_by(f.category())

Legend: Error message: the spec expects the value error "A group by applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the group by first, or group the rows after them in a separate step" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/is_in_of_a_number_and_text`

    f.find_all([f.id_()], f.id_().is_in([1, "a"]))

Legend: Error message: the spec expects the type error "A list of values to test against must be of the type tested, but the value is number and one in the list is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = text

### `companies/company_error/is_in_with_a_missing_value`

    f.find_all([f.id_()], f.id_().is_in([1, None]))

Legend: Error message: the spec expects the type error "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead" but Legend refuses the query with "Collection element must have a multiplicity [1]"

### `companies/company_error/is_not_in_with_a_missing_value`

    f.find_all([f.id_()], f.id_().is_not_in([None, 2]))

Legend: Error message: the spec expects the type error "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead" but Legend refuses the query with "Collection element must have a multiplicity [1]"

### `companies/company_error/select_of_a_column_named_twice`

    f.find_all([f.name(), f.name()]).select("name")

Legend: Error message: the spec expects the value error "Each column of a result needs its own name, but "name" is used more than once: rename them with an alias" but Legend refuses the query with "The column 'name' can't be found in the relation (Name:String[1], Name_2:String[1])"

### `companies/company_error/select_of_a_column_that_is_not_there`

    f.find_all([f.name()]).select("nope")

Legend: Error message: the spec expects the value error "No column "nope" in this result: its columns are "name"" but Legend refuses the query with "The column 'nope' can't be found in the relation (Name:String[1])"

### `companies/company_error/text_compared_with_a_number`

    f.find_all([f.id_()], f.name().eq(1))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is text and the other is number" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: character varying = integer

### `companies/company_error/text_cut_to_a_negative_stop`

    f.find_all([f.name()[:-1]])

Legend: Error message: the spec expects the value error "Text cannot be cut from the start to -1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: negative substring length not allowed"

### `companies/company_error/text_joined_with_a_number`

    f.find_all([(f.name() + 1)])

Legend: Error message: the spec expects the type error "Joining needs text on each side, but one side is of type whole number" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/when_of_a_column_that_is_not_a_condition`

    f.find_all([when(f.id_()).then(1).otherwise(2)])

Legend: Error message: the spec expects the type error "A condition must be a comparison, a null check, a membership test, an exists test, a boolean column, or an and/or combination of those" but Legend refuses the query with "Can't find a match for function 'if(Integer[1],LambdaFunction<{->Integer[1]}>[1],LambdaFunction<{->Integer[1]}>[1])'.

### `companies/company_error/when_with_a_date_and_a_number`

    f.find_all([when((f.id_() > 1)).then(date('2020-01-01')).otherwise(1)])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give date or datetime and number" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

### `companies/company_error/when_with_a_later_branch_of_another_type`

    f.find_all([when((f.id_() > 1)).then(1).when((f.id_() > 3)).then("a").otherwise(2)])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give number and text" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

### `companies/company_error/when_with_branches_of_a_number_and_text`

    f.find_all([when((f.id_() > 1)).then(1).otherwise("a")])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give number and text" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

## Legend gives other rows (38)

### `companies_scalar/companies_string_scalar/a_concatenation_with_a_quote_in_a_part`

    f.find_all([f.id_(), (f.name() + "it's").alias("with_a_quote")], (f.id_() > 1)).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta corpit's], [3, Hello Worldit's], [4, xit's], [5, ], [6, abit's], [7, au caféit's], [8, O'Brien Ltdit's], [9, 50% offit's], [10, 500 offit's], [11, a_bit's], [12, axbit's], [13, wow!it's], [14, wowit's], [15, plainit's], [16, back\slash%it's], [17, backslashit's], [18, trailing!it's]] but Legend gave [[2, beta corpit's], [3, Hello Worldit's], [4, xit's], [5, it's], [6, abit

### `join_conditions/join_conditions_person/a_condition_on_one_hop_of_a_property_mapped_through_another_table`

    f.find_all([f.id_(), f.active_firms().legal_name()]).order_by(f.id_().ascending(), f.active_firms().legal_name().ascending())

Legend: Rows: expected [[1, ], [1, Alpha], [2, ], [3, ], [4, Beta], [5, ], [6, ]] but Legend gave [[1, Alpha], [1, ], [2, ], [3, ], [4, Beta], [5, ], [6, ]]

### `companies/companies_constant/a_few_microseconds_added_to_and_taken_from_a_datetime_constant`

    f.find_all([(constant(datetime('2016-08-10T08:55:30')) + interval(5)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(1500000)).alias("minus"), (constant(datetime('2016-08-10T08:55:30')) + interval(1209600000000)).alias("two_weeks")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T08:55:30.000005, 2016-08-10T08:55:28.500000, 2016-08-24T08:55:30]] but Legend gave [[2016-08-10 08:55:30.000005, 2016-08-10 08:55:28.5, 2016-08-24 08:55:30.0]]

### `companies/companies_constant/a_negative_interval_added_to_and_taken_from_a_datetime_constant`

    f.find_all([(constant(datetime('2016-08-10T08:55:30')) + interval(-1500000)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(-1500000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T08:55:28.500000, 2016-08-10T08:55:31.500000]] but Legend gave [[2016-08-10 08:55:28.5, 2016-08-10 08:55:31.5]]

### `companies_missing_category/companies_missing_category/a_pattern_of_the_upper_case_of_a_name_does_not_match_a_missing_name`

    f.find_all([f.id_()], f.name().upper().matches("AC.*E")).order_by(f.id_().ascending())

Legend: Rows: expected [[1]] but Legend gave []

### `companies/companies_constant/a_regular_expression_matches_anywhere_in_the_text`

    f.find_all([f.id_()], constant("Customer X Complaints").matches("X.*Compl").and_(f.id_().eq(1)))

Legend: Rows: expected [[1]] but Legend gave []

### `companies/companies_constant/a_regular_expression_that_is_anchored_matches_only_there`

    f.find_all([f.id_()], ~constant("abc").matches("^b").and_(constant("abc").matches("b")).and_(f.id_().eq(1)))

Legend: Rows: expected [[1]] but Legend gave []

### `companies_scalar/companies_string_scalar/a_result_of_no_characters_is_the_empty_string`

    f.find_all([f.id_(), f.name().right(0).alias("right_of_zero"), f.name().right(4).alias("right_of_a_short_name"), f.category().repeat(0).alias("repeat_zero_times"), f.category().repeat(-1).alias("repeat_a_negative_number_of_times"), f.name()[5].alias("slice_past_the_end")], f.id_().is_in([4, 6])).order_by(f.id_().ascending())

Legend: Rows: expected [[4, , x, , , ], [6, , ab, , , ]] but Legend gave [[4, x, x, , , ], [6, b, ab, , , ]]

### `companies_missing_category/companies_missing_category/a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes`

    f.find_all([f.id_(), f.category().alias("category")]).order_by(f.category().alias("category").ascending(), f.id_().ascending())

Legend: Rows: expected [[2, ], [4, ], [5, ], [3, Finance], [1, Technology]] but Legend gave [[3, Finance], [1, Technology], [2, ], [4, ], [5, ]]

### `companies_scalar/companies_string_scalar/an_argument_is_kept_at_each_step_of_a_chain`

    f.find_all([f.id_(), f.name().lower().left(4).alias("lower_then_left"), f.name().substring(1, 3).upper().alias("substring_then_upper")], f.id_().is_in([2, 3])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta, ETA], [3, hell, ELL]] but Legend gave [[2, bet, BET], [3, hel, HEL]]

### `companies_missing_category/companies_missing_category/an_equality_and_an_inequality_of_a_missing_value_are_columns`

    f.find_all([f.id_(), (f.category() == "Finance").alias("finance"), (f.category() != "Finance").alias("not finance")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true], [2, false, true], [3, true, false], [4, false, true], [5, false, true]] but Legend gave [[1, false, true], [2, , true], [3, true, false], [4, , true], [5, , true]]

### `companies_scalar/companies_string_scalar/contains_a_backslash_matches_the_backslash`

    f.find_all([f.id_(), f.name()], f.name().contains("\\slash")).order_by(f.id_().ascending())

Legend: Rows: expected [[16, back\slash%]] but Legend gave [[16, back\slash%], [17, backslash]]

### `companies/companies_constant/date_constant_first_day_of_a_period`

    f.find_all([constant(date('2024-01-31')).first_day_of_week().alias("week"), constant(date('2024-01-31')).first_day_of_month().alias("month"), constant(date('2024-01-31')).first_day_of_quarter().alias("quarter"), constant(date('2024-01-31')).first_day_of_year().alias("year")], f.id_().eq(1))

Legend: Rows: expected [[2024-01-29, 2024-01-01, 2024-01-01, 2024-01-01]] but Legend gave [[2024-01-29 00:00:00.0, 2024-01-01 00:00:00.0, 2024-01-01 00:00:00.0, 2024-01-01 00:00:00.0]]

### `companies/companies_constant/date_constant_moved`

    f.find_all([constant(date('2024-01-31')).add_days(1).alias("add_days"), constant(date('2024-01-31')).add_months(1).alias("add_months"), constant(date('2024-01-31')).add_years(1).alias("add_years"), constant(date('2024-01-31')).subtract_days(31).alias("subtract_days"), constant(date('2024-01-31')).subtract_months(1).alias("subtract_months"), constant(date('2024-01-31')).subtract_years(1).alias("subtract_years"), (constant(date('2024-01-31')) + interval(172800000000)).alias("plus"), (constant(date('2024-01-31')) - interval(172800000000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2024-02-01, 2024-02-29, 2025-01-31, 2023-12-31, 2023-12-31, 2023-01-31, 2024-02-02, 2024-01-29]] but Legend gave [[2024-02-01 00:00:00.0, 2024-02-29 00:00:00.0, 2025-01-31 00:00:00.0, 2023-12-31 00:00:00.0, 2023-12-31 00:00:00.0, 2023-01-31 00:00:00.0, 2024-02-02 00:00:00.0, 2024-01-29 00:00:00.0]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2023-12-31_to_2024-01-01`

    f.find_all([constant(date('2023-12-31')).diff_years(date('2024-01-01')).alias("years"), constant(date('2023-12-31')).diff_months(date('2024-01-01')).alias("months"), constant(date('2023-12-31')).diff_weeks(date('2024-01-01')).alias("weeks"), constant(date('2023-12-31')).diff_days(date('2024-01-01')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[1, 1, 1, 1]] but Legend gave [[1.0, 1.0, 0.0, 1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-11_to_2024-03-10`

    f.find_all([constant(date('2024-03-11')).diff_years(date('2024-03-10')).alias("years"), constant(date('2024-03-11')).diff_months(date('2024-03-10')).alias("months"), constant(date('2024-03-11')).diff_weeks(date('2024-03-10')).alias("weeks"), constant(date('2024-03-11')).diff_days(date('2024-03-10')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 0, -1, -1]] but Legend gave [[0.0, 0.0, 0.0, -1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-04-01`

    f.find_all([constant(date('2024-03-31')).diff_years(date('2024-04-01')).alias("years"), constant(date('2024-03-31')).diff_months(date('2024-04-01')).alias("months"), constant(date('2024-03-31')).diff_weeks(date('2024-04-01')).alias("weeks"), constant(date('2024-03-31')).diff_days(date('2024-04-01')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 1, 1, 1]] but Legend gave [[0.0, 1.0, 0.0, 1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2025-01-06_to_2025-01-05`

    f.find_all([constant(date('2025-01-06')).diff_years(date('2025-01-05')).alias("years"), constant(date('2025-01-06')).diff_months(date('2025-01-05')).alias("months"), constant(date('2025-01-06')).diff_weeks(date('2025-01-05')).alias("weeks"), constant(date('2025-01-06')).diff_days(date('2025-01-05')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 0, -1, -1]] but Legend gave [[0.0, 0.0, 0.0, -1]]

### `companies/companies_constant/datetime_constant_difference`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).diff_hours(datetime('2016-08-10T12:00:00')).alias("hours"), constant(datetime('2016-08-10T08:55:30')).diff_minutes(datetime('2016-08-10T09:55:30')).alias("minutes"), constant(datetime('2016-08-10T08:55:30')).diff_seconds(datetime('2016-08-10T08:56:00')).alias("seconds"), constant(datetime('2016-08-10T08:55:30')).diff_days(datetime('2016-08-12T08:55:30')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[4, 60, 30, 2]] but Legend gave [[3, 60, 30, 0 years 0 mons 2 days 0 hours 0 mins 0.0 secs]]

### `companies/companies_constant/datetime_constant_moved`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).add_hours(2).alias("add_hours"), constant(datetime('2016-08-10T08:55:30')).add_minutes(5).alias("add_minutes"), constant(datetime('2016-08-10T08:55:30')).add_seconds(40).alias("add_seconds"), constant(datetime('2016-08-10T08:55:30')).add_days(1).alias("add_days"), constant(datetime('2016-08-10T08:55:30')).subtract_hours(1).alias("subtract_hours"), constant(datetime('2016-08-10T08:55:30')).subtract_minutes(5).alias("subtract_minutes"), (constant(datetime('2016-08-10T08:55:30')) + interval(10800000000)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(1800000000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T10:55:30, 2016-08-10T09:00:30, 2016-08-10T08:56:10, 2016-08-11T08:55:30, 2016-08-10T07:55:30, 2016-08-10T08:50:30, 2016-08-10T11:55:30, 2016-08-10T08:25:30]] but Legend gave [[2016-08-10 10:55:30.0, 2016-08-10 09:00:30.0, 2016-08-10 08:56:10.0, 2016-08-11 08:55:30.0, 2016-08-10 07:55:30.0, 2016-08-10 08:50:30.0, 2016-08-10 11:55:30.0, 2016-08-10 08:25:30.0]]

### `companies_scalar/companies_string_scalar/expression_is_in`

    f.find_all([f.id_()], f.name().substring(0, 4).is_in(["beta", "Hell"])).order_by(f.id_().ascending())

Legend: Rows: expected [[2], [3]] but Legend gave []

### `companies_scalar/companies_string_scalar/expression_is_not_in`

    f.find_all([f.id_()], f.name().substring(0, 4).is_not_in(["beta", "Hell"])).order_by(f.id_().ascending())

Legend: Rows: expected [[1], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15], [16], [17], [18]] but Legend gave [[1], [2], [3], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15], [16], [17], [18]]

### `companies/companies_constant/float_constant_trigonometry`

    f.find_all([constant(0.5).sin().alias("sin"), constant(0.5).cos().alias("cos"), constant(0.5).tan().alias("tan"), constant(0.5).asin().alias("asin"), constant(0.5).acos().alias("acos"), constant(0.5).atan().alias("atan"), constant(1.0).atan2(2).alias("atan2"), constant(0.5).exp().alias("exp"), constant(0.5).log().alias("log")], f.id_().eq(1))

Legend: Rows: expected [[0.479425538604203, 0.8775825618903728, 0.5463024898437905, 0.5235987755982988, 1.0471975511965976, 0.46364760900080615, 0.4636476090008061, 1.6487212707001282, -0.6931471805599453]] but Legend gave [[0.479425538604203, 0.8775825618903728, 0.5463024898437905, 0.5235987755982989, 1.0471975511965979, 0.4636476090008061, 0.4636476090008061, 1.6487212707001281, -0.6931471805599453]]

### `companies/companies_constant/functions_of_a_text_constant_chain`

    f.find_all([constant(" Hello ").strip().upper().alias("two"), constant("Hello").upper().length().alias("then_length"), constant("Hello").reverse().left(2).alias("three")], f.id_().eq(1))

Legend: Rows: expected [[HELLO, 5, ol]] but Legend gave [[HELLO, 5, o]]

### `companies_scalar/companies_string_scalar/left_four`

    f.find_all([f.name().left(4)], f.id_().eq(2))

Legend: Rows: expected [[beta]] but Legend gave [[bet]]

### `companies/company/negate_a_regular_expression_match`

    f.find_all([f.name()], ~f.name().matches("Corp|Ltd")).order_by(f.name().ascending())

Legend: Rows: expected [[Acme Industries], [Gamma LLC]] but Legend gave [[Acme Corp], [Acme Industries], [Beta Corp], [Delta Ltd], [Gamma LLC]]

### `companies_missing_category/companies_missing_category/not_over_a_pattern_does_not_match_a_missing_name`

    f.find_all([f.id_()], ~f.name().matches("Corp")).order_by(f.id_().ascending())

Legend: Rows: expected [[3], [4]] but Legend gave [[1], [2], [3], [4]]

### `companies_missing_category/companies_missing_category/not_over_an_and_is_pushed_in_to_each_side`

    f.find_all([f.id_()], ~(f.category() == "Finance").and_((f.id_() < 5))).order_by(f.id_().ascending())

Legend: Rows: expected [[1], [2], [4], [5]] but Legend gave [[1], [5]]

### `companies_missing_category/companies_missing_category/not_over_like_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~f.category().starts_with("Tech")).order_by(f.id_().ascending())

Legend: Rows: expected [[3]] but Legend gave [[2], [3], [4], [5]]

### `companies_scalar/companies_string_scalar/right_four`

    f.find_all([f.name().right(4)], f.id_().eq(2))

Legend: Rows: expected [[corp]] but Legend gave [[ corp]]

### `companies_scalar/companies_string_scalar/right_of_a_long_a_short_a_missing_and_a_non_ascii_name`

    f.find_all([f.id_(), f.name().right(4)], f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, corp], [3, orld], [5, ], [6, ab], [7, café]] but Legend gave [[2,  corp], [3, World], [5, ], [6, ab], [7,  café]]

### `companies/companies_constant/round_of_a_decimal_halfway_rounds_to_the_even_number`

    f.find_all([constant(decimal('0.5')).round().alias("half"), constant(decimal('2.5')).round().alias("two_and_a_half"), constant(decimal('-2.5')).round().alias("negative_two_and_a_half"), constant(decimal('1.25')).round(1).alias("to_a_place"), constant(decimal('1.35')).round(1).alias("to_a_place_up")], f.id_().eq(1))

Legend: Rows: expected [[0, 2, -2, 1.2, 1.4]] but Legend gave [[1, 3, -3, 1.3, 1.4]]

### `companies/companies_constant/round_of_a_value_halfway_rounds_to_the_even_number`

    f.find_all([constant(0.5).round().alias("half"), constant(1.5).round().alias("one_and_a_half"), constant(2.5).round().alias("two_and_a_half"), constant(-2.5).round().alias("negative_two_and_a_half"), constant(2.4).round().alias("below_half"), constant(2.6).round().alias("above_half")], f.id_().eq(1))

Legend: Rows: expected [[0.0, 2.0, 2.0, -2.0, 2.0, 3.0]] but Legend gave [[1, 2, 3, -3, 2, 3]]

### `companies_scalar/companies_string_scalar/starts_with_a_backslash_after_a_word`

    f.find_all([f.id_(), f.name()], f.name().starts_with("back\\")).order_by(f.id_().ascending())

Legend: Rows: expected [[16, back\slash%]] but Legend gave []

### `companies_scalar/companies_string_scalar/substring_from_six`

    f.find_all([f.name().substring(6)], f.id_().eq(3))

Legend: Rows: expected [[World]] but Legend gave [[ World]]

### `companies_scalar/companies_string_scalar/substring_zero_five`

    f.find_all([f.name().substring(0, 5)], f.id_().eq(3))

Legend: Rows: expected [[Hello]] but Legend gave [[Hell]]

### `companies_scalar/companies_string_scalar/the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name`

    f.find_all([f.id_(), f.name().left(4).alias("left"), f.name()[1].alias("from_one"), f.name()[1:4].alias("one_to_four")], f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta, eta corp, eta], [3, Hell, ello World, ell], [5, , , ], [6, ab, b, b], [7, au c, u café, u c]] but Legend gave [[2, bet, beta corp, beta], [3, Hel, Hello World, Hell], [5, , , ], [6, ab, ab, ab], [7, au , au café, au c]]

### `join_conditions/join_conditions_employee/the_join_followed_from_the_other_end_swaps_the_sides`

    f.find_all([f.id_(), f.reports().name()]).order_by(f.id_().ascending(), f.reports().name().ascending())

Legend: Rows: expected [[1, Bob], [2, Flo], [3, ], [4, ], [5, ], [6, ]] but Legend gave [[1, ], [2, Ann], [3, ], [4, ], [5, ], [6, Bob]]

## The spec expects an error: Legend runs the query and gives rows (26)

### `companies/company_error/a_constant_that_is_a_list`

    f.find_all([constant([1]).alias("x")])

Legend: Error: the spec expects the type error "A constant column holds a boolean, number, text, date, datetime or interval" but Legend runs the query and gives 5 rows

### `companies/company_error/a_constant_that_is_infinite_is_refused`

    f.find_all([f.id_(), constant(float('-inf')).alias("x")])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_date_given_to_a_class_with_no_milestoning`

    f.find_all("2024-01-02", [f.id_()])

Legend: Error: the spec expects the type error "The columns of a query must be given as a list: dates come first only for a class with milestoning" but Legend runs the query and gives 5 rows

### `places/places_person/a_filter_reading_through_another_navigation_and_a_column_of_the_person_is_refused`

    f.find_all([f.name(), f.locations().filter(lambda each: (each.region().name().eq("East") & (each.visits() > f.id_()))).place()])

Legend: Error: the spec expects the unsupported error "A filter of a step that reads through another step reads only that step and the steps below it, not id" but Legend runs the query and gives 5 rows

### `companies/company_error/a_having_after_a_limit`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).limit(1).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 1 rows

### `companies/company_error/a_having_after_an_offset`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).offset(1).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 2 rows

### `companies/company_error/a_having_after_an_order`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).order_by(f.category().ascending()).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 3 rows

### `companies/company_error/a_having_after_distinct`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).distinct().having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 3 rows

### `companies/company_error/a_number_that_is_infinite_is_refused`

    f.find_all([(f.id_() + float('inf'))])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_number_that_is_not_a_number_is_refused`

    f.find_all([(f.id_() + float('nan'))])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_quantile_method_hazen`

    f.find_all([f.id_().quantile(0.5, method="hazen")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "hazen" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_higher`

    f.find_all([f.id_().quantile(0.5, method="higher")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "higher" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_lower`

    f.find_all([f.id_().quantile(0.5, method="lower")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "lower" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_median_unbiased`

    f.find_all([f.id_().quantile(0.5, method="median_unbiased")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "median_unbiased" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_midpoint`

    f.find_all([f.id_().quantile(0.5, method="midpoint")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "midpoint" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_that_is_not_linear_or_inverted_cdf`

    f.find_all([f.id_().quantile(0.5, method="nearest")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "nearest" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_standard_deviation_with_ddof_2`

    f.find_all([f.id_().std(ddof=2)])

Legend: Error: the spec expects the value error "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but 2 was given" but Legend runs the query and gives 1 rows

### `companies/company_error/a_variance_with_ddof_below_0`

    f.find_all([f.id_().var(ddof=-1)])

Legend: Error: the spec expects the value error "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but -1 was given" but Legend runs the query and gives 1 rows

### `companies/company_error/an_aggregate_in_a_group_by`

    f.find_all([f.id_().sum()]).group_by(f.id_().sum())

Legend: Error: the spec expects the value error "A group by must be of columns, not of an aggregate: group by the column, and filter by the aggregate with a having condition" but Legend runs the query and gives 1 rows

### `companies/company_error/is_in_of_no_values`

    f.find_all([f.id_()], f.id_().is_in([]))

Legend: Error: the spec expects the value error "A list of values to test against must have at least one value" but Legend runs the query and gives 0 rows

### `companies/company_error/is_not_in_of_no_values`

    f.find_all([f.id_()], f.id_().is_not_in([]))

Legend: Error: the spec expects the value error "A list of values to test against must have at least one value" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_at_a_single_position`

    f.find_all([f.name()[1]])

Legend: Error: the spec expects the type error "Text can be cut only with a range of characters, not a single position" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_from_a_negative_start_to_a_stop`

    f.find_all([f.name()[-3:5]])

Legend: Error: the spec expects the value error "Text cannot be cut from -3 to 5: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_to_a_stop_before_the_start`

    f.find_all([f.name()[3:1]])

Legend: Error: the spec expects the value error "Text cannot be cut from 3 to 1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_to_the_position_it_starts_at`

    f.find_all([f.name()[3:3]])

Legend: Error: the spec expects the value error "Text cannot be cut from 3 to 3: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/when_with_a_branch_that_is_a_list`

    f.find_all([when((f.id_() > 1)).then([1]).otherwise(2)])

Legend: Error: the spec expects the type error "A branch of a conditional must be a column, an expression or a value, not a list" but Legend runs the query and gives 5 rows

## Legend refuses a function of a property that can be missing, which the finder accepts (25)

### `companies_scalar/companies_string_scalar/a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is`

    f.find_all([f.id_(), ((f.name() + "-") + (f.category() + "-")).alias("nested")], (f.id_() > 1)).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `companies/company/concat_a_function_of_a_column`

    f.find_all([((f.name().upper() + "/") + f.category().lower())]).order_by(f.name().ascending()).limit(1)

Legend: Can't find a match for function 'toLower(String[0..1])'.

### `companies/company/concat_columns_and_text`

    f.find_all([(((f.name() + " (") + f.category()) + ")")]).order_by(f.name().ascending()).limit(2)

Legend: Collection element must have a multiplicity [1]

### `companies/company/concat_two_columns_with_nothing_between`

    f.find_all([f.id_(), (f.name() + f.category())]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `companies_missing_category/companies_missing_category/every_kind_of_condition_on_a_missing_value_is_false_as_a_column`

    f.find_all([f.id_(), (f.category().length() > 7).alias("longer"), (f.category().upper() == "FINANCE").alias("function"), f.category().is_in(["Finance"]).alias("in"), f.category().contains("Tech").alias("like"), ~(f.category() == "Finance").alias("not")]).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies/company/filter_comparing_two_expressions`

    f.find_all([f.id_()], (f.name().length() > (f.category().length() + 1))).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `people_denormalised/person_denormalised/filter_on_a_nested_embedded_property`

    f.find_all([f.first_name()], f.firm().address().name().ends_with("west"))

Legend: Can't find a match for function 'endsWith(String[*],String[1])'.

### `companies/company/filter_on_joined_text`

    f.find_all([f.id_()], (((f.name() + "/") + f.category()) == "Beta Corp/Technology"))

Legend: Collection element must have a multiplicity [1]

### `companies_missing_category/companies_missing_category/greater_than_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() > 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/greater_than_or_equal_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() >= 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `people_denormalised/person_denormalised/group_by_an_embedded_property`

    f.find_all([f.firm().legal_name(), when(f.address().name().starts_with("1")).then(1).otherwise(0).sum()]).group_by(f.firm().legal_name()).order_by(f.firm().legal_name().ascending())

Legend: Can't find a match for function 'startsWith(String[*],String[1])'.

### `companies/company/if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails`

    f.find_all([f.name()], when(f.category().eq("Finance")).then(True)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'filter(Company[*],LambdaFunction<{Company[1]->Boolean[0..1]}>[1])'.

### `companies_missing_category/companies_missing_category/is_not_in_on_a_function_matches_a_missing_value`

    f.find_all([f.id_()], f.category().upper().is_not_in(["FINANCE"])).order_by(f.id_().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `companies_missing_category/companies_missing_category/less_than_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() < 8)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/less_than_or_equal_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() <= 10)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_scalar/companies_string_scalar/mul_operator`

    f.find_all([(f.name() * 2)], f.id_().eq(2))

Legend: Can't find a match for function 'times(Any[2])'.

### `companies_missing_category/companies_missing_category/not_equal_on_a_function_matches_a_missing_value`

    f.find_all([f.id_()], (f.category().upper() != "FINANCE")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_equal_on_an_expression_matches_a_missing_value`

    f.find_all([f.id_()], (f.category().length() != 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_over_an_ordering_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~(f.category().length() < 8)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~(f.category().length() > f.name().length())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/ordering_two_expressions_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() < f.name().length())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category_window/qcut_and_shift_with_no_order_go_by_the_column`

    f.find_all([f.id_(), f.id_().qcut(2).alias("half"), f.id_().shift(1).alias("id_before"), f.name().shift(1).alias("name_before")]).order_by(f.id_().ascending())

Legend: Can't find a match for function 'over()'.

### `companies/companies_constant/text_constant_length_and_pieces`

    f.find_all([constant("Hello").length().alias("length"), constant("Hello").left(2).alias("left"), constant("Hello").right(2).alias("right"), constant("ab").repeat(2).alias("repeat"), (constant("ab") * 3).alias("times"), constant("Hello").replace("l", "L").alias("replace"), constant("Hello").substring(1, 3).alias("substring"), constant("Hello")[1:3].alias("slice"), constant("Hello")[::-1].alias("backwards")], f.id_().eq(1))

Legend: Can't find a match for function 'times(Any[2])'.

### `places/places_person/the_same_condition_in_the_query_drops_the_person_with_no_location`

    f.find_all([f.name(), f.locations().place()], f.locations().place().is_in(["Hoboken", "New York"])).order_by(f.name().ascending(), f.locations().place().ascending())

Legend: Can't find a match for function 'in(String[*],String[2])'.

### `companies_scalar/companies_string_scalar/upper_and_lower_of_non_ascii_letters`

    f.find_all([f.id_(), f.name().upper().alias("upper_name"), f.category().upper().alias("upper_category"), constant("ÀÉÎ Ñ").lower().alias("lower")], f.id_().eq(7))

Legend: Can't find a match for function 'toUpper(String[0..1])'.

## The result has other column names (and its rows, where they can be, are compared too) (18)

### `companies/company/a_limit_then_an_offset_drops_from_the_rows_taken`

    f.find_all([f.id_()]).order_by(f.id_().ascending()).limit(3).offset(1)

Legend: Columns: expected id but Legend gave Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken`

    f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()).limit(3).order_by(f.name().descending())

Legend: Columns: expected id,name but Legend gave Id,Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/an_offset_then_an_order_by_another_column_orders_the_rows_left`

    f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()).offset(1).order_by(f.name().descending())

Legend: Columns: expected id,name but Legend gave Id,Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_is_less_than_count_where_values_repeat`

    f.find_all([f.category().count(), f.category().count_distinct()])

Legend: Columns: expected Category Count,Category Count Distinct but Legend gave Count Category,Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_of_the_whole_result`

    f.find_all([f.category().count_distinct()])

Legend: Columns: expected Category Count Distinct but Legend gave Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_per_group`

    f.find_all([f.category(), f.name().count_distinct()]).group_by(f.category()).order_by(f.category().ascending())

Legend: Columns: expected Category,Name Count Distinct but Legend gave Category,Count Distinct Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_with_a_filter`

    f.find_all([f.category().count_distinct()], f.name().starts_with("Acme"))

Legend: Columns: expected Category Count Distinct but Legend gave Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_id_attribute`

    f.find_all([f.id_().count()])

Legend: Columns: expected Id Count but Legend gave Count Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_attribute`

    f.find_all([f.name().count()])

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_ne_technology`

    f.find_all([f.name().count()], f.category().ne("Technology"))

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_technology_filter`

    f.find_all([f.name().count()], f.category().eq("Technology"))

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `companies_scalar/companies_string_scalar/slice_negative_start`

    f.find_all([f.name()[-4]], f.id_().eq(2))

Legend: Columns: expected Right Name but Legend gave Substring Name

Legend: Rows: expected [[corp]] but Legend gave [[beta]]

### `companies_scalar/companies_string_scalar/slice_reverse`

    f.find_all([f.name()[::-1]], f.id_().eq(2))

Legend: Columns: expected Reverse Name but Legend gave Substring Name

Legend: the rows are the rows of the spec (compared by position)

### `companies_scalar/companies_string_scalar/slice_stop_only`

    f.find_all([f.name()[:4]], f.id_().eq(2))

Legend: Columns: expected Left Name but Legend gave Substring Name

Legend: Rows: expected [[beta]] but Legend gave [[bet]]

### `companies/company/sort_by_an_aggregate_ascending`

    f.find_all([f.category(), f.id_().count()]).group_by(f.category()).order_by(f.id_().count().ascending(), f.category().descending())

Legend: Columns: expected Category,Id Count but Legend gave Category,Count Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/sort_by_an_aggregate_descending_then_a_column`

    f.find_all([f.category(), f.id_().count()]).group_by(f.category()).order_by(f.id_().count().descending(), f.category().ascending())

Legend: Columns: expected Category,Id Count but Legend gave Category,Count Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/sum_of_a_constant_counts_the_rows`

    f.find_all([constant(1).sum()])

Legend: Columns: expected Sum Expression but Legend gave Sum 1

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/the_lowest_three_in_a_descending_order`

    f.find_all([f.id_()]).order_by(f.id_().ascending()).limit(3).order_by(f.id_().descending())

Legend: Columns: expected id but Legend gave Id

Legend: the rows are the rows of the spec (compared by position)

## Another error from Legend (12)

### `companies_missing_category/companies_missing_category/all_and_any_leave_out_a_missing_value`

    f.find_all([f.category().is_in(["Technology", "Finance"]).all().alias("all_known"), f.category().eq("Nothing").any().alias("any_nothing"), f.category().eq("Finance").any().alias("any_finance"), f.category().eq("Technology").all().alias("all_technology")])

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies/company/all_and_any_of_a_condition_per_group`

    f.find_all([f.category(), (f.id_() > 0).all().alias("All"), (f.id_() > 3).any().alias("Any")]).group_by(f.category()).order_by(f.category().ascending())

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies_missing_category/companies_missing_category/all_and_any_of_a_group_of_only_missing_values_are_the_identity`

    f.find_all([f.category(), f.category().eq("Technology").all().alias("all_technology"), f.category().eq("Finance").any().alias("any_finance"), (f.id_() > 0).all().alias("all_ids")]).group_by(f.category()).order_by(f.category().ascending())

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies_missing_category/companies_missing_category/all_and_any_of_no_rows_are_the_identity`

    f.find_all([(f.id_() > 0).all().alias("all_ids"), (f.id_() > 0).any().alias("any_ids")], f.id_().eq(99))

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies/companies_constant/date_constant_parts`

    f.find_all([constant(date('2024-01-31')).year().alias("year"), constant(date('2024-01-31')).month().alias("month"), constant(date('2024-01-31')).day().alias("day"), constant(date('2024-01-31')).quarter().alias("quarter"), constant(date('2024-01-31')).week_of_year().alias("week"), constant(date('2024-01-31')).day_of_week().alias("day_of_week")], f.id_().eq(1))

Legend: Assert failure at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure line:4124 column:4), "->at(...) function is supported only after direct access of 1->MANY properties. Current expression: Enumeration Quarter -> enumValues() -> at([$number, 1] -> minus())"

### `companies/companies_constant/datetime_constant_parts`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).year().alias("year"), constant(datetime('2016-08-10T08:55:30')).month().alias("month"), constant(datetime('2016-08-10T08:55:30')).day().alias("day"), constant(datetime('2016-08-10T08:55:30')).hour().alias("hour"), constant(datetime('2016-08-10T08:55:30')).minute().alias("minute"), constant(datetime('2016-08-10T08:55:30')).second().alias("second"), constant(datetime('2016-08-10T08:55:30')).quarter().alias("quarter"), constant(datetime('2016-08-10T08:55:30')).week_of_year().alias("week"), constant(datetime('2016-08-10T08:55:30')).day_of_week().alias("day_of_week")], f.id_().eq(1))

Legend: Assert failure at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure line:4124 column:4), "->at(...) function is supported only after direct access of 1->MANY properties. Current expression: Enumeration Quarter -> enumValues() -> at([$number, 1] -> minus())"

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959`

    f.find_all([constant(datetime('2024-03-10T08:00:00')).diff_hours(datetime('2024-03-10T08:59:59')).alias("hours"), constant(datetime('2024-03-10T08:00:00')).diff_minutes(datetime('2024-03-10T08:59:59')).alias("minutes"), constant(datetime('2024-03-10T08:00:00')).diff_seconds(datetime('2024-03-10T08:59:59')).alias("seconds"), constant(datetime('2024-03-10T08:00:00')).diff_days(datetime('2024-03-10T08:59:59')).alias("days"), constant(datetime('2024-03-10T08:00:00')).diff_weeks(datetime('2024-03-10T08:59:59')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000`

    f.find_all([constant(datetime('2024-03-10T08:59:59')).diff_hours(datetime('2024-03-10T09:00:00')).alias("hours"), constant(datetime('2024-03-10T08:59:59')).diff_minutes(datetime('2024-03-10T09:00:00')).alias("minutes"), constant(datetime('2024-03-10T08:59:59')).diff_seconds(datetime('2024-03-10T09:00:00')).alias("seconds"), constant(datetime('2024-03-10T08:59:59')).diff_days(datetime('2024-03-10T09:00:00')).alias("days"), constant(datetime('2024-03-10T08:59:59')).diff_weeks(datetime('2024-03-10T09:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900`

    f.find_all([constant(datetime('2024-03-10T09:01:00')).diff_hours(datetime('2024-03-10T08:59:00')).alias("hours"), constant(datetime('2024-03-10T09:01:00')).diff_minutes(datetime('2024-03-10T08:59:00')).alias("minutes"), constant(datetime('2024-03-10T09:01:00')).diff_seconds(datetime('2024-03-10T08:59:00')).alias("seconds"), constant(datetime('2024-03-10T09:01:00')).diff_days(datetime('2024-03-10T08:59:00')).alias("days"), constant(datetime('2024-03-10T09:01:00')).diff_weeks(datetime('2024-03-10T08:59:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000`

    f.find_all([constant(datetime('2023-12-31T23:59:59')).diff_hours(datetime('2024-01-01T00:00:00')).alias("hours"), constant(datetime('2023-12-31T23:59:59')).diff_minutes(datetime('2024-01-01T00:00:00')).alias("minutes"), constant(datetime('2023-12-31T23:59:59')).diff_seconds(datetime('2024-01-01T00:00:00')).alias("seconds"), constant(datetime('2023-12-31T23:59:59')).diff_days(datetime('2024-01-01T00:00:00')).alias("days"), constant(datetime('2023-12-31T23:59:59')).diff_weeks(datetime('2024-01-01T00:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000`

    f.find_all([constant(datetime('2024-03-10T23:59:59')).diff_hours(datetime('2024-03-11T00:00:00')).alias("hours"), constant(datetime('2024-03-10T23:59:59')).diff_minutes(datetime('2024-03-11T00:00:00')).alias("minutes"), constant(datetime('2024-03-10T23:59:59')).diff_seconds(datetime('2024-03-11T00:00:00')).alias("seconds"), constant(datetime('2024-03-10T23:59:59')).diff_days(datetime('2024-03-11T00:00:00')).alias("days"), constant(datetime('2024-03-10T23:59:59')).diff_weeks(datetime('2024-03-11T00:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/the_microsecond_of_a_datetime_constant`

    f.find_all([constant(datetime('2024-02-29T10:00:00.123456')).microsecond().alias("some"), constant(datetime('2024-12-31T23:59:59.999999')).microsecond().alias("largest"), constant(datetime('2024-01-01T00:00:00.000001')).microsecond().alias("smallest"), constant(datetime('2024-01-01T00:00:05.000020')).microsecond().alias("leading_zeros"), constant(datetime('1969-12-31T23:59:59.250000')).microsecond().alias("before_1970")], f.id_().eq(1))

Legend: Function does not exist 'microsecond(DateTime[1])'

## Not translated

These specs are not run in Legend yet: the query has no Pure spelling in the generator.

- 16: the finder method embedding
- 10: Legend has no equivalent of to_view: it has no views to create and read back
- 7: the mapping puts the queries of a class together as sets of a union
- 5: Pure's sort has no placement of the missing values (nulls first or last)
- 3: Pure's lag and lead have no fill value for the rows that have no row to read
- 2: a cut of text with a step: Pure's substring has none
- 2: an aggregate inside an expression that no reduce can say
- 1: a group_by key that is not a column of the result
- 1: vector search (nearest): Legend has no vector type or distance functions, so it is left with the embedding specs
- 1: a rank with a direction of its own: Legend's window is ordered by its order
- 1: a having on an aggregate that the result does not give
