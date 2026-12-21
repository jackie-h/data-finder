"""
Test specifications for a value that can be missing, using companies_mapping.md.

Uses a dataset in which two companies have no category, which Company.category (multiplicity 0..1) allows. A
missing value is different from any value, so ``!=`` against a value matches it, and ``==``
does not. The ``OR IS NULL`` is written for any column, a required property and a primary key included.

``NOT IN`` is the same: ``is_not_in`` and a ``~`` over ``is_in`` match a missing value, for a column and for a function of one (Legend writes
``NOT (x IN ...) OR x IS NULL``). A ``~`` over a pattern or an ordering leaves a missing value out, as SQL does.

A sort puts a missing value where Legend's database does, as the smallest value: first when ascending and last when descending.
``nulls="first"`` or ``nulls="last"`` on the sort says otherwise. The SQL says where a missing value goes for every sort, so the same
rows come in the same order on every engine.

    companies — id INT, name VARCHAR, category VARCHAR (NULL for ids 2 and 4; id 5 has no name either)
"""

from datafinder_examples_tests.spec import FinderSpec, TestExpectation

COMPANIES_MISSING_CATEGORY_SPECS = FinderSpec(
    finder_name="CompanyFinder",
    mapping_file="companies_mapping.md",
    expectations=[
        # --- a condition as a column: true or false for every row, a missing value included ---
        TestExpectation(
            name="a_condition_is_a_column",
            query=lambda f: f.find_all([(f.id_() > 3).alias("big")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_condition_next_to_a_plain_column",
            query=lambda f: f.find_all([f.id_(), (f.id_() > 3).alias("big")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_in_and_is_none_are_columns",
            query=lambda f: f.find_all([f.id_(), f.id_().is_in([1, 2]).alias("low"), f.category().is_none().alias("no category")])
            .order_by(f.id_().ascending()),
        ),
        # --- a condition as a column is true or false for every row, a missing value included (never missing), as in a filter, where such a row is left out ---
        TestExpectation(
            name="an_equality_and_an_inequality_of_a_missing_value_are_columns",
            query=lambda f: f.find_all([f.id_(), (f.category() == "Finance").alias("finance"), (f.category() != "Finance").alias("not finance")])
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="every_kind_of_condition_on_a_missing_value_is_false_as_a_column",
            query=lambda f: f.find_all([f.id_(), (f.category().length() > 7).alias("longer"), (f.category().upper() == "FINANCE").alias("function"),
                                        f.category().is_in(["Finance"]).alias("in"), f.category().contains("Tech").alias("like"),
                                        (~(f.category() == "Finance")).alias("not")])
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category() != "Finance").order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="ne_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().ne("Technology")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_on_a_function_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().upper() != "FINANCE").order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_on_an_expression_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().length() != 7).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_on_a_column_of_a_result_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_(), f.category().alias("category")])
            .filter(lambda r: r.category != "Finance").order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_between_two_columns_matches_a_missing_value",
            # company 5 has neither, and two missing values are not different
            query=lambda f: f.find_all([f.id_()], f.category() != f.name()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_in_a_having_matches_a_missing_value",
            query=lambda f: f.find_all([f.category(), f.id_().sum().alias("total")]).group_by(f.category())
            .having(f.category().ne("Finance")).order_by(f.id_().sum().ascending()),
        ),
        TestExpectation(
            name="equal_between_two_columns_matches_two_missing_values",
            # company 5 has neither a name nor a category; a missing value is not equal to a value
            query=lambda f: f.find_all([f.id_()], f.category() == f.name()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="less_than_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().length() < 8).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="less_than_or_equal_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().length() <= 10).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="greater_than_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().length() > 7).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="greater_than_or_equal_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().length() >= 7).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="ordering_two_expressions_does_not_match_a_missing_value",
            # Technology is 10 long and Acme Corp 9; Finance is 7 and Gamma LLC 9; the others have a missing side
            query=lambda f: f.find_all([f.id_()], f.category().length() < f.name().length()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_an_equality_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~(f.category() == "Finance")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_a_not_equal_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~(f.category() != "Finance")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_an_equality_of_two_columns_does_not_match_two_missing_values",
            query=lambda f: f.find_all([f.id_()], ~(f.category() == f.name())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_a_not_equal_of_two_columns_matches_two_missing_values",
            query=lambda f: f.find_all([f.id_()], ~(f.category() != f.name())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_an_and_is_pushed_in_to_each_side",
            # not Finance (1, 2, 4, 5), or not under 5 (5)
            query=lambda f: f.find_all([f.id_()], ~((f.category() == "Finance").and_(f.id_() < 5))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_an_ordering_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~(f.category().length() < 8)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_none_filters_the_rows_with_no_category",
            query=lambda f: f.find_all([f.id_()], f.category().is_none()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_not_none_filters_the_rows_with_a_category_and_shows_it",
            query=lambda f: f.find_all([f.id_(), f.category()], f.category().is_not_none()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the one row with neither a name nor a category is 5
            name="is_none_of_two_columns_combined_with_and",
            query=lambda f: f.find_all([f.id_()], f.name().is_none().and_(f.category().is_none())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the OR IS NULL of is_not_in on a nullable column is in brackets under an AND: without them id 2 (no category) would match too
            name="is_not_in_of_a_nullable_column_under_an_and_keeps_its_brackets",
            query=lambda f: f.find_all([f.id_()], (f.id_() > 3).and_(f.category().is_not_in(["Technology"]))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # is_in and is_not_in together: Technology and Finance, without the id 1
            name="is_in_combined_with_is_not_in_of_another_column",
            query=lambda f: f.find_all([f.id_()], f.category().is_in(["Technology", "Finance"]).and_(f.id_().is_not_in([1]))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_in_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().is_in(["Finance", "Technology"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_not_in_matches_a_missing_value",
            # not Finance: Technology (1) and the three with no category (2, 4, 5)
            query=lambda f: f.find_all([f.id_()], f.category().is_not_in(["Finance"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_not_in_a_list_of_two_matches_only_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().is_not_in(["Finance", "Technology"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_not_in_on_a_function_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().upper().is_not_in(["FINANCE"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_is_not_in_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~f.category().is_not_in(["Finance"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_is_in_matches_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~f.category().is_in(["Finance"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="like_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().starts_with("Tech")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_like_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], ~f.category().starts_with("Tech")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_like_does_not_match_a_missing_name",
            # id 5 has no name: a NOT over a pattern leaves a missing value out, as over an ordering
            query=lambda f: f.find_all([f.id_()], ~f.name().contains("Corp")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value",
            # not a category longer than the name: Finance (7) is shorter than Gamma LLC (9), and Technology (10) is longer than Acme Corp (9); the ids with no category are left out
            query=lambda f: f.find_all([f.id_()], ~(f.category().length() > f.name().length())).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_a_pattern_inside_an_or_does_not_match_a_missing_value",
            # not Corp: Gamma LLC (3) and Delta Ltd (4), and the id 5 that has no name is let in by the other side of the OR and not by the NOT
            query=lambda f: f.find_all([f.id_()], (~f.name().contains("Corp")) | (f.id_() == 5)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_pattern_of_the_upper_case_of_a_name_does_not_match_a_missing_name",
            query=lambda f: f.find_all([f.id_()], f.name().upper().regex_search("AC.*E")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_a_pattern_does_not_match_a_missing_name",
            # Gamma LLC (3) and Delta Ltd (4) do not match Corp, and id 5 with no name is left out
            query=lambda f: f.find_all([f.id_()], ~f.name().regex_search("Corp")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a pattern that any text matches (the empty text too) does not match a missing name: id 5 is left out
            name="a_full_match_does_not_match_a_missing_name",
            query=lambda f: f.find_all([f.id_()], f.name().regex_fullmatch(".*")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_over_a_full_match_does_not_match_a_missing_name",
            # Gamma LLC (3) and Delta Ltd (4) are not a full match of ".*Corp", and id 5 with no name is left out
            query=lambda f: f.find_all([f.id_()], ~f.name().regex_fullmatch(".*Corp")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="equal_does_not_match_a_missing_value",
            query=lambda f: f.find_all([f.id_()], f.category().eq("Finance")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_with_another_condition",
            query=lambda f: f.find_all([f.id_()], f.category().ne("Finance").and_(f.id_() < 3))
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_on_a_required_property_also_has_the_null_alternative",
            query=lambda f: f.find_all([f.id_()], f.name() != "Acme Corp").order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_equal_on_a_primary_key_also_has_the_null_alternative",
            query=lambda f: f.find_all([f.id_()], f.id_() != 1).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_missing_value_sorts_first_when_ascending",
            # 2 and 4 have no category, then Finance (3) and Technology (1)
            query=lambda f: f.find_all([f.id_()]).order_by(f.category().ascending(), f.id_().ascending()),
        ),
        TestExpectation(
            name="a_missing_value_sorts_last_when_descending",
            query=lambda f: f.find_all([f.id_()]).order_by(f.category().descending(), f.id_().ascending()),
        ),
        TestExpectation(
            name="an_ascending_sort_can_put_a_missing_value_last",
            query=lambda f: f.find_all([f.id_()]).order_by(f.category().ascending(nulls="last"), f.id_().ascending()),
        ),
        TestExpectation(
            name="a_descending_sort_can_put_a_missing_value_first",
            query=lambda f: f.find_all([f.id_()]).order_by(f.category().descending(nulls="first"), f.id_().ascending()),
        ),
        TestExpectation(
            name="a_sort_says_where_a_missing_value_goes_whatever_the_column",
            query=lambda f: f.find_all([f.id_()]).order_by(f.id_().descending()),
        ),
        TestExpectation(
            name="a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes",
            query=lambda f: f.find_all([f.id_(), f.category().alias("category")]).order_by(f.category().alias("category").ascending(), f.id_().ascending()),
        ),
        # --- all() and any() of a condition (BOOL_AND, BOOL_OR): a missing value is left out, and a group with nothing else (or no rows) is the identity: all is true and any is false ---
        TestExpectation(
            name="all_and_any_leave_out_a_missing_value",
            query=lambda f: f.find_all([f.category().is_in(["Technology", "Finance"]).all().alias("all_known"),
                                        f.category().eq("Nothing").any().alias("any_nothing"),
                                        f.category().eq("Finance").any().alias("any_finance"),
                                        f.category().eq("Technology").all().alias("all_technology")]),
        ),
        TestExpectation(
            name="all_and_any_of_a_group_of_only_missing_values_are_the_identity",
            query=lambda f: f.find_all([f.category(), f.category().eq("Technology").all().alias("all_technology"),
                                        f.category().eq("Finance").any().alias("any_finance"),
                                        (f.id_() > 0).all().alias("all_ids")]).group_by(f.category()).order_by(f.category().ascending()),
        ),
        TestExpectation(
            name="all_and_any_of_no_rows_are_the_identity",
            query=lambda f: f.find_all([(f.id_() > 0).all().alias("all_ids"), (f.id_() > 0).any().alias("any_ids")], f.id_().eq(99)),
        ),
    ],
)


# Windows over the companies of that dataset: the category is missing for ids 2, 4 and 5 (which form one partition: a missing value is a partition of its own),
# and the name is missing for id 5. Technology is id 1 alone and Finance id 3 alone.
COMPANIES_MISSING_CATEGORY_WINDOW_SPECS = FinderSpec(
    finder_name="CompanyFinder",
    mapping_file="companies_mapping.md",
    expectations=[
        # --- a missing value in the ordering is put where the sort says: the partition of ids 2, 4 and 5 has the names Beta Corp, Delta Ltd and none ---
        TestExpectation(
            name="a_running_sum_puts_a_missing_ordering_value_where_it_is_told",
            query=lambda f: f.find_all([
                f.id_(),
                f.id_().sum().over(partition_by=[f.category()], order_by=[f.name().ascending(nulls="last")]).alias("none_last"),
                f.id_().sum().over(partition_by=[f.category()], order_by=[f.name().ascending(nulls="first")]).alias("none_first"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- shift: the row before (or after) in the partition, and the fill value where there is none ---
        TestExpectation(
            name="shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start",
            query=lambda f: f.find_all([
                f.id_(), f.id_().shift(1, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="shift_fills_the_start_of_each_partition_with_the_fill_value",
            query=lambda f: f.find_all([
                f.id_(), f.id_().shift(1, fill_value=0, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="shift_ahead_fills_the_end_of_each_partition_with_the_fill_value",
            query=lambda f: f.find_all([
                f.id_(), f.id_().shift(-1, fill_value=-1, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("after"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- qcut in each partition: ntile of 3 rows into 2 buckets is 1, 1, 2, and into 4 buckets (more than rows) 1, 2, 3 ---
        TestExpectation(
            name="qcut_two_buckets_in_each_partition",
            query=lambda f: f.find_all([
                f.id_(), f.id_().qcut(2, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("half"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket",
            query=lambda f: f.find_all([
                f.id_(), f.id_().qcut(4, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("quarter"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- rank: tied missing values share a rank, and the next one skips (min) or does not (dense) ---
        TestExpectation(
            name="tied_missing_values_share_a_rank_and_the_next_rank_skips",
            query=lambda f: f.find_all([
                f.id_(),
                f.id_().rank(method="min", order_by=[f.category().ascending(nulls="first")]).alias("min_rank"),
                f.id_().rank(method="dense", order_by=[f.category().ascending(nulls="first")]).alias("dense_rank"),
            ]).order_by(f.id_().ascending()),
        ),
        # with no order_by, rank, qcut and shift order by the column itself: smallest first, or largest first with ascending=False
        TestExpectation(
            name="rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest",
            query=lambda f: f.find_all([
                f.id_(),
                f.id_().rank().alias("id_up"),
                f.id_().rank(ascending=False).alias("id_down"),
                f.category().rank().alias("category_up"),
                f.category().rank(ascending=False).alias("category_down"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="qcut_and_shift_with_no_order_go_by_the_column",
            query=lambda f: f.find_all([
                f.id_(),
                f.id_().qcut(2).alias("half"),
                f.id_().shift(1).alias("id_before"),
                f.name().shift(1).alias("name_before"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- first and last with no order go by the column itself, smallest first and a missing value first (the names of the rows by id are 1 Acme Corp, 2 Beta Corp, 3 Gamma LLC, 4 Delta Ltd,
        # and none for 5). A first value is not skipped when it is missing, and the last value is of the rows up to the row itself, as the frame of a window with an order is ---
        TestExpectation(
            name="first_and_last_with_no_order_go_by_the_column",
            query=lambda f: f.find_all([
                f.id_(), f.id_().first().alias("id_first"), f.id_().last().alias("id_last"),
                f.name().first().alias("name_first"), f.name().last().alias("name_last"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="first_and_last_with_no_order_in_a_partition",
            query=lambda f: f.find_all([
                f.id_(), f.name().first(partition_by=[f.category()]).alias("name_first"), f.name().last(partition_by=[f.category()]).alias("name_last"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="first_of_a_descending_order_is_the_largest_and_a_missing_value_goes_where_it_is_told",
            query=lambda f: f.find_all([
                f.id_(), f.name().first(order_by=[f.name().descending()]).alias("largest"),
                f.name().first(order_by=[f.name().descending(nulls="first")]).alias("missing_first"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- shift by two rows, by none, and past the end: a row with a missing value is a row, and the fill is for no row at all ---
        TestExpectation(
            name="shift_by_two_rows_back_and_ahead",
            query=lambda f: f.find_all([
                f.id_(), f.id_().shift(2, order_by=[f.id_().ascending()]).alias("two_before"), f.id_().shift(-2, order_by=[f.id_().ascending()]).alias("two_after"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="shift_by_nothing_is_the_row_itself",
            query=lambda f: f.find_all([
                f.id_(), f.name().shift(0, order_by=[f.id_().ascending()]).alias("same"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="shift_of_a_text_fills_where_there_is_no_row_and_not_where_the_row_has_no_value",
            query=lambda f: f.find_all([
                f.id_(), f.name().shift(-1, fill_value="none", order_by=[f.id_().ascending()]).alias("next_name"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- a window function given its window afterwards: .over() on a rank and on a shift ---
        TestExpectation(
            name="a_window_function_is_given_its_window_with_over",
            query=lambda f: f.find_all([
                f.id_(),
                f.id_().rank().over(partition_by=[f.category()], order_by=[f.id_().descending()]).alias("rank_in_category"),
                f.id_().shift(1).over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before_in_category"),
            ]).order_by(f.id_().ascending()),
        ),
        # --- over on the aggregate of a string, and of a missing measure: id 5 has no name ---
        TestExpectation(
            name="a_running_maximum_and_minimum_of_a_string_in_a_partition",
            query=lambda f: f.find_all([
                f.id_(),
                f.name().max().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("latest"),
                f.name().min().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("earliest"),
            ]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_running_count_does_not_count_a_missing_value",
            query=lambda f: f.find_all([
                f.id_(), f.name().count().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("named"),
            ]).order_by(f.id_().ascending()),
        ),
    ],
)
