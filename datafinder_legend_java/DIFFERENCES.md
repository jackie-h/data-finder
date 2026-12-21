# Where the specs and Legend differ

Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on PostgreSQL in a container), and its columns and rows are compared with the CSV of the spec. A failure is a difference, left as it is: the generator does not work around what Legend refuses.

- passed: 59
- different: 51
- not translated (ignored): 205

## The spec expects an error: Legend refuses the query in other words (23)

### `companies/company_error/a_function_of_text_joined_with_a_number`

    f.find_all([(f.name().upper() + 1)])

Legend: Error message: the spec expects the type error "Joining needs text on each side, but one side is of type whole number" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_join_condition_that_is_not_a_comparison`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: 5, how="inner")

Legend: Error message: the spec expects the type error "A join condition gives a comparison, such as a.key == b.key (combine comparisons with & and |, each in brackets)" but Legend refuses the query with "Execution error at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery_deprecated.pure line:646 column:44), "Cast exception: Integer cannot be cast to Boolean""

### `companies/company_error/a_join_of_results_with_a_column_of_the_same_name`

    f.find_all([f.id_(), f.name()]).join(f.find_all([f.id_(), f.category()]), lambda a, b: (a.id == b.id), how="inner")

Legend: Error message: the spec expects the value error "A join needs the columns of its two sides named differently, but ['id'] are on both: name them with alias(), or extend() then select()" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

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

### `companies/company_error/a_query_that_selects_nothing`

    f.find_all([])

Legend: Error message: the spec expects the value error "A query must select at least one column" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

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

### `companies/company_error/an_order_by_a_column_the_result_does_not_show_after_a_limit`

    f.find_all([f.id_()]).limit(3).order_by(f.name().ascending())

Legend: Error message: the spec expects the value error "The rows after a limit or an offset are ordered by the columns of the result: ['id'] (result["name"].ascending())" but Legend refuses the query with "The column 'Name' can't be found in the relation (Id:Integer[1])"

### `companies/company_error/is_in_of_a_number_and_text`

    f.find_all([f.id_()], f.id_().is_in([1, "a"]))

Legend: Error message: the spec expects the type error "A list of values to test against must be of the type tested, but the value is number and one in the list is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = text

### `companies/company_error/text_compared_with_a_number`

    f.find_all([f.id_()], f.name().eq(1))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is text and the other is number" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: character varying = integer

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

## Legend sorts by a column of the result only: the query sorts by a column that it does not give (16)

### `companies/company/a_comparison_as_a_column`

    f.find_all([f.name(), f.category().eq("Technology")]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies/company/a_condition_as_a_column_next_to_a_filter`

    f.find_all([f.name(), (f.id_() > 3)], f.category().eq("Finance")).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies/company/a_membership_test_as_a_column`

    f.find_all([f.id_().is_in([1, 3])]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Expression:Boolean[1])

### `companies/company/alias_names_a_function_of_a_column`

    f.find_all([f.name().upper().alias("Loud")]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Loud:String[1])

### `companies/company/concat_text_before_a_column`

    f.find_all([("Company: " + f.name())]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Expression:String[1])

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

### `companies/company/sort_by_a_concat_descending`

    f.find_all([f.id_()]).order_by(((f.name() + "/") + f.category()).descending())

Legend: The column 'Expression' can't be found in the relation (Id:Integer[1])

### `companies/company/sort_by_a_function_of_a_column_descending`

    f.find_all([f.id_()]).order_by(f.name().upper().descending())

Legend: The column 'Upper Name' can't be found in the relation (Id:Integer[1])

### `companies/company/text_functions_chain`

    f.find_all([f.name().upper().length()]).order_by(f.name().ascending()).limit(2)

Legend: The column 'Name' can't be found in the relation (Length Upper Name:Integer[1])

## Legend refuses a function of a property that can be missing, which the finder accepts (5)

### `companies/company/concat_a_function_of_a_column`

    f.find_all([((f.name().upper() + "/") + f.category().lower())]).order_by(f.name().ascending()).limit(1)

Legend: Can't find a match for function 'toLower(String[0..1])'.

### `companies/company/concat_columns_and_text`

    f.find_all([(((f.name() + " (") + f.category()) + ")")]).order_by(f.name().ascending()).limit(2)

Legend: Collection element must have a multiplicity [1]

### `companies/company/concat_two_columns_with_nothing_between`

    f.find_all([f.id_(), (f.name() + f.category())]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `companies/company/filter_comparing_two_expressions`

    f.find_all([f.id_()], (f.name().length() > (f.category().length() + 1))).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies/company/filter_on_joined_text`

    f.find_all([f.id_()], (((f.name() + "/") + f.category()) == "Beta Corp/Technology"))

Legend: Collection element must have a multiplicity [1]

## The result has other column names (and its rows, where they can be, are compared too) (4)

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

### `companies/company/the_lowest_three_in_a_descending_order`

    f.find_all([f.id_()]).order_by(f.id_().ascending()).limit(3).order_by(f.id_().descending())

Legend: Columns: expected id but Legend gave Id

Legend: the rows are the rows of the spec (compared by position)

## The spec expects an error: Legend runs the query and gives rows (3)

### `companies/company_error/a_constant_that_is_a_list`

    f.find_all([constant([1]).alias("x")])

Legend: Error: the spec expects the type error "A constant column holds a boolean, number, text, date, datetime or interval" but Legend runs the query and gives 5 rows

### `companies/company_error/is_in_of_no_values`

    f.find_all([f.id_()], f.id_().is_in([]))

Legend: Error: the spec expects the value error "A list of values to test against must have at least one value" but Legend runs the query and gives 0 rows

### `companies/company_error/when_with_a_branch_that_is_a_list`

    f.find_all([when((f.id_() > 1)).then([1]).otherwise(2)])

Legend: Error: the spec expects the type error "A branch of a conditional must be a column, an expression or a value, not a list" but Legend runs the query and gives 5 rows

## Not translated

These specs are not run in Legend yet: the query has no Pure spelling in the generator.

- 16: the finder method embedding
- 13: the query function concatenate
- 11: the column function sum
- 11: the column function count
- 10: the query function distinct
- 9: the column function diff_years
- 9: the keywords of join
- 8: the finder method count
- 7: a slice node
- 7: the query function to_view
- 6: the column function diff_hours
- 6: the column function percentile
- 6: the keywords of quantile
- 6: the keywords of rank
- 5: the column function matches
- 4: a float node
- 4: the column function count_distinct
- 3: the column function abs
- 3: the column function year
- 3: the column function ceil
- 3: the column function is_not_in
- 3: the function count_all
- 2: the column function round
- 2: the column function add_days
- 2: the column function strip
- 2: a interval node
- 2: the query function select
- 2: the function exists
- 2: a query that is not a relation
- 2: the query function slice
- 2: the keywords of std
- 2: the keywords of var
- 2: the column function power
- 2: the keywords of shift
- 2: the column function join
- 1: the column function sin
- 1: the column function diff_days
- 1: the column function add_hours
- 1: the column function first_day_of_week
- 1: the column function microsecond
- 1: the column function left
- 1: a group_by key that is not a column of the result
- 1: the query function join
- 1: a join of the kind cross
- 1: the query function nearest
- 1: the literal None
- 1: find_all without a list of columns
- 1: the column function quantile
- 1: the column function fill_null
- 1: an index of something that is not a result
- 1: the column function min
- 1: a column that is not a column
- 1: the column function is_none
- 1: the column function replace
- 1: the column function var
- 1: a filter that is not a condition
- 1: the keywords of first
- 1: the column function max
- 1: the keywords of last
- 1: the column function all
- 1: the keywords of qcut
