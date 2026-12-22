package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies_missing_category/companies_missing_category_window: do not edit.
public class CompaniesMissingCategoryCompaniesMissingCategoryWindowTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies_missing_category");
    }

    @Test
    public void t_a_running_count_does_not_count_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/a_running_count_does_not_count_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~named: {p, w, r|$r.'Count Name'} : y|$y->count())->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/a_running_count_does_not_count_a_missing_value"), true, false);
    }

    @Test
    public void t_a_running_maximum_and_minimum_of_a_string_in_a_partition() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/a_running_maximum_and_minimum_of_a_string_in_a_partition.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~latest: {p, w, r|$r.'Max Name'} : y|$y->max())->extend(over(~[Category], [ascending(~Id)]), ~earliest: {p, w, r|$r.'Min Name'} : y|$y->min())->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/a_running_maximum_and_minimum_of_a_string_in_a_partition"), true, false);
    }

    @Test
    @Ignore("Pure's sort has no placement of the missing values (nulls first or last)")
    public void t_a_running_sum_puts_a_missing_ordering_value_where_it_is_told() {}

    @Test
    public void t_a_window_function_is_given_its_window_with_over() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/a_window_function_is_given_its_window_with_over.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [descending(~Id)]), ~rank_in_category: {p, w, r|$p->rank($w, $r)})->extend(over(~[Category], [ascending(~Id)]), ~before_in_category: {p, w, r|$p->lag($r).Id})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/a_window_function_is_given_its_window_with_over"), true, false);
    }

    @Test
    public void t_first_and_last_with_no_order_go_by_the_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/first_and_last_with_no_order_go_by_the_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~id_first: {p, w, r|$p->first($w, $r).Id})->extend(over([ascending(~Id)]), ~id_last: {p, w, r|$p->last($w, $r).Id})->extend(over([ascending(~Name)]), ~name_first: {p, w, r|$p->first($w, $r).Name})->extend(over([ascending(~Name)]), ~name_last: {p, w, r|$p->last($w, $r).Name})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_go_by_the_column"), true, false);
    }

    @Test
    public void t_first_and_last_with_no_order_in_a_partition() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/first_and_last_with_no_order_in_a_partition.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Name)]), ~name_first: {p, w, r|$p->first($w, $r).Name})->extend(over(~[Category], [ascending(~Name)]), ~name_last: {p, w, r|$p->last($w, $r).Name})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_in_a_partition"), true, false);
    }

    @Test
    @Ignore("Pure's sort has no placement of the missing values (nulls first or last)")
    public void t_first_of_a_descending_order_is_the_largest_and_a_missing_value_goes_where_it_is_told() {}

    @Test
    public void t_qcut_and_shift_with_no_order_go_by_the_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/qcut_and_shift_with_no_order_go_by_the_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(), ~half: {p, w, r|$p->ntile($r, 2)})->extend(over(), ~id_before: {p, w, r|$p->lag($r).Id})->extend(over(), ~name_before: {p, w, r|$p->lag($r).Name})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/qcut_and_shift_with_no_order_go_by_the_column"), true, false);
    }

    @Test
    public void t_qcut_two_buckets_in_each_partition() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/qcut_two_buckets_in_each_partition.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~half: {p, w, r|$p->ntile($r, 2)})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/qcut_two_buckets_in_each_partition"), true, false);
    }

    @Test
    public void t_qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~quarter: {p, w, r|$p->ntile($r, 4)})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket"), true, false);
    }

    @Test
    public void t_rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~id_up: {p, w, r|$p->rank($w, $r)})->extend(over([descending(~Id)]), ~id_down: {p, w, r|$p->rank($w, $r)})->extend(over([ascending(~Category)]), ~category_up: {p, w, r|$p->rank($w, $r)})->extend(over([descending(~Category)]), ~category_down: {p, w, r|$p->rank($w, $r)})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest"), true, false);
    }

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_shift_ahead_fills_the_end_of_each_partition_with_the_fill_value() {}

    @Test
    public void t_shift_by_nothing_is_the_row_itself() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/shift_by_nothing_is_the_row_itself.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~same: {p, w, r|$p->lag($r, 0).Name})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/shift_by_nothing_is_the_row_itself"), true, false);
    }

    @Test
    public void t_shift_by_two_rows_back_and_ahead() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/shift_by_two_rows_back_and_ahead.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~two_before: {p, w, r|$p->lag($r, 2).Id})->extend(over([ascending(~Id)]), ~two_after: {p, w, r|$p->lead($r, 2).Id})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/shift_by_two_rows_back_and_ahead"), true, false);
    }

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_shift_fills_the_start_of_each_partition_with_the_fill_value() {}

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_shift_of_a_text_fills_where_there_is_no_row_and_not_where_the_row_has_no_value() {}

    @Test
    public void t_shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category_window/shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~before: {p, w, r|$p->lag($r).Id})->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category_window/shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start"), true, false);
    }

    @Test
    @Ignore("Pure's sort has no placement of the missing values (nulls first or last)")
    public void t_tied_missing_values_share_a_rank_and_the_next_rank_skips() {}
}
