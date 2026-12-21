# Where the specs and Legend differ

Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on PostgreSQL in a container), and its columns and rows are compared with the CSV of the spec. A failure is a difference, left as it is: the generator does not work around what Legend refuses.

- passed: 59
- different: 25
- not translated (ignored): 231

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

## Not translated

These specs are not run in Legend yet: the query has no Pure spelling in the generator.

- 93: a query that must be refused: Legend is not asked
- 15: a let node
- 10: the column function count
- 10: the finder method embedding
- 9: the column function diff_years
- 9: the keywords of join
- 8: the finder method count
- 6: the column function diff_hours
- 6: the query function distinct
- 5: the column function matches
- 5: the keywords of rank
- 4: the column function count_distinct
- 4: the column function sum
- 3: the column function abs
- 3: the column function year
- 3: the column function ceil
- 2: the column function round
- 2: the column function add_days
- 2: the column function strip
- 2: a interval node
- 2: the column function power
- 2: the keywords of shift
- 2: the function count_all
- 2: the column function join
- 1: the column function sin
- 1: the column function diff_days
- 1: the column function add_hours
- 1: the column function first_day_of_week
- 1: the column function microsecond
- 1: the column function left
- 1: the query function slice
- 1: the column function min
- 1: a column that is not a column
- 1: a index node
- 1: the column function is_none
- 1: the column function replace
- 1: the column function var
- 1: a filter that is not a condition
- 1: the column function is_not_in
- 1: the keywords of first
- 1: the keywords of var
- 1: the column function max
- 1: the keywords of std
- 1: the keywords of last
- 1: the column function all
- 1: the keywords of qcut
