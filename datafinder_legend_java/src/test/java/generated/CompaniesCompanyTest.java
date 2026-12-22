package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies/company: do not edit.
public class CompaniesCompanyTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies");
    }

    @Test
    public void t_a_combined_condition_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_combined_condition_as_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Expression: x|(($x.category == 'Finance') || $x.name->startsWith('Acme'))])->sort([ascending(~Id)])\n}\n", "companies/company/a_combined_condition_as_a_column"), true, false);
    }

    @Test
    public void t_a_comparison_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_comparison_as_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Expression: x|($x.category == 'Technology'), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])->limit(3)\n}\n", "companies/company/a_comparison_as_a_column"), true, false);
    }

    @Test
    public void t_a_condition_as_a_column_next_to_a_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_condition_as_a_column_next_to_a_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Finance'))->project(~[Name: x|$x.name, Expression: x|($x.id > 3), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])\n}\n", "companies/company/a_condition_as_a_column_next_to_a_filter"), true, false);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_a_distance_is_compared_like_a_number() {}

    @Test
    public void t_a_full_match_of_a_pattern_that_has_its_own_anchors() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_full_match_of_a_pattern_that_has_its_own_anchors.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->matches('^Beta Corp$'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/a_full_match_of_a_pattern_that_has_its_own_anchors"), true, false);
    }

    @Test
    public void t_a_full_match_of_an_alternation_holds_each_side_to_the_whole_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_full_match_of_an_alternation_holds_each_side_to_the_whole_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->matches('Acme|Acme Corp'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/a_full_match_of_an_alternation_holds_each_side_to_the_whole_text"), true, false);
    }

    @Test
    public void t_a_full_match_of_the_whole_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_full_match_of_the_whole_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->matches('Acme .*'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/a_full_match_of_the_whole_text"), true, false);
    }

    @Test
    public void t_a_limit_after_a_larger_limit_keeps_the_smaller() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_after_a_larger_limit_keeps_the_smaller.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(5)->limit(2)\n}\n", "companies/company/a_limit_after_a_larger_limit_keeps_the_smaller"), true, false);
    }

    @Test
    public void t_a_limit_after_a_smaller_limit_keeps_the_smaller() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_after_a_smaller_limit_keeps_the_smaller.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(2)->limit(5)\n}\n", "companies/company/a_limit_after_a_smaller_limit_keeps_the_smaller"), true, false);
    }

    @Test
    public void t_a_limit_then_an_offset_drops_from_the_rows_taken() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_then_an_offset_drops_from_the_rows_taken.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[id: x|$x.id])->sort([ascending(~id)])->limit(3)->drop(1)\n}\n", "companies/company/a_limit_then_an_offset_drops_from_the_rows_taken"), true, false);
    }

    @Test
    public void t_a_limit_then_an_order_by_another_column_orders_the_rows_taken() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[id: x|$x.id, name: x|$x.name])->sort([ascending(~id)])->limit(3)->sort([descending(~name)])\n}\n", "companies/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken"), true, false);
    }

    @Test
    public void t_a_limit_then_distinct_removes_repeats_from_the_rows_taken() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_then_distinct_removes_repeats_from_the_rows_taken.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[category: x|$x.category])->sort([ascending(~category)])->limit(3)->distinct()->sort([ascending(~category)])\n}\n", "companies/company/a_limit_then_distinct_removes_repeats_from_the_rows_taken"), true, false);
    }

    @Test
    public void t_a_membership_test_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_membership_test_as_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|$x.id->in([1, 3]), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])->limit(3)\n}\n", "companies/company/a_membership_test_as_a_column"), true, false);
    }

    @Test
    public void t_a_null_check_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_null_check_as_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|$x.name->isEmpty(), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])->limit(2)\n}\n", "companies/company/a_null_check_as_a_column"), true, false);
    }

    @Test
    public void t_a_part_of_the_text_is_not_a_full_match() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_part_of_the_text_is_not_a_full_match.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->matches('Acme')))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/a_part_of_the_text_is_not_a_full_match"), true, false);
    }

    @Test
    public void t_a_text_function_of_a_text_function() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_text_function_of_a_text_function.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Replace Upper Name': x|$x.name->toUpper()->replace('ACME', 'X'), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~['Replace Upper Name'])->limit(1)\n}\n", "companies/company/a_text_function_of_a_text_function"), true, false);
    }

    @Test
    public void t_aggregate_over_a_window_keeps_every_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/aggregate_over_a_window_keeps_every_row.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category]), ~'Max Id': {p, w, r|$r.'Max Id'} : y|$y->max())->sort([ascending(~Id)])\n}\n", "companies/company/aggregate_over_a_window_keeps_every_row"), true, false);
    }

    @Test
    public void t_alias_again_replaces_the_name() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_again_replaces_the_name.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Second: x|$x.name])->sort([ascending(~Second)])->limit(1)\n}\n", "companies/company/alias_again_replaces_the_name"), true, false);
    }

    @Test
    public void t_alias_names_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_a_function_of_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Loud: x|$x.name->toUpper(), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~[Loud])->limit(1)\n}\n", "companies/company/alias_names_a_function_of_a_column"), true, false);
    }

    @Test
    public void t_alias_names_an_aggregate() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_an_aggregate.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~[Companies: x|$x._0 : y|$y->count()])\n}\n", "companies/company/alias_names_an_aggregate"), false, false);
    }

    @Test
    public void t_alias_names_the_columns() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_the_columns.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Company: x|$x.name, Sector: x|$x.category])->sort([ascending(~Company)])->limit(2)\n}\n", "companies/company/alias_names_the_columns"), true, false);
    }

    @Test
    public void t_alias_names_the_same_column_twice() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_the_same_column_twice.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[A: x|$x.name, B: x|$x.name])->sort([ascending(~A)])->limit(1)\n}\n", "companies/company/alias_names_the_same_column_twice"), true, false);
    }

    @Test
    public void t_all_and_any_of_a_condition_per_group() throws Exception {
        LegendHarness.assertRows("companies/expected/company/all_and_any_of_a_condition_per_group.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|($x.id > 0), _2: x|($x.id > 3)])->groupBy(~[Category], ~[All: x|$x._1 : y|$y->forAll(v|$v), Any: x|$x._2 : y|$y->exists(v|$v)])->sort([ascending(~Category)])\n}\n", "companies/company/all_and_any_of_a_condition_per_group"), true, false);
    }

    @Test
    public void t_an_offset_after_an_offset_skips_both() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_offset_after_an_offset_skips_both.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->drop(2)->drop(1)\n}\n", "companies/company/an_offset_after_an_offset_skips_both"), true, false);
    }

    @Test
    public void t_an_offset_then_an_order_by_another_column_orders_the_rows_left() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_offset_then_an_order_by_another_column_orders_the_rows_left.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[id: x|$x.id, name: x|$x.name])->sort([ascending(~id)])->drop(1)->sort([descending(~name)])\n}\n", "companies/company/an_offset_then_an_order_by_another_column_orders_the_rows_left"), true, false);
    }

    @Test
    public void t_an_offset_then_distinct_removes_repeats_from_the_rows_left() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_offset_then_distinct_removes_repeats_from_the_rows_left.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[category: x|$x.category])->sort([ascending(~category)])->drop(1)->distinct()->sort([ascending(~category)])\n}\n", "companies/company/an_offset_then_distinct_removes_repeats_from_the_rows_left"), true, false);
    }

    @Test
    public void t_an_order_by_then_distinct() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_order_by_then_distinct.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->sort([ascending(~Category)])->distinct()\n}\n", "companies/company/an_order_by_then_distinct"), true, false);
    }

    @Test
    public void t_chained_order_by_an_aggregate_makes_it_primary() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_an_aggregate_makes_it_primary.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~[n: x|$x._1 : y|$y->count()])->sort([ascending(~Category)])->sort([descending(~n)])\n}\n", "companies/company/chained_order_by_an_aggregate_makes_it_primary"), true, false);
    }

    @Test
    public void t_chained_order_by_makes_the_later_sort_primary() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_makes_the_later_sort_primary.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Name)])->sort([ascending(~Category)])\n}\n", "companies/company/chained_order_by_makes_the_later_sort_primary"), true, false);
    }

    @Test
    public void t_chained_order_by_of_three_calls() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_of_three_calls.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Id)])->sort([descending(~Name)])->sort([ascending(~Category)])\n}\n", "companies/company/chained_order_by_of_three_calls"), true, false);
    }

    @Test
    public void t_chained_order_by_replaces_the_direction_of_a_column_sorted_again() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_replaces_the_direction_of_a_column_sorted_again.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->sort([descending(~Name)])\n}\n", "companies/company/chained_order_by_replaces_the_direction_of_a_column_sorted_again"), true, false);
    }

    @Test
    public void t_chained_order_by_the_same_aggregate_made_again_adds_a_sort() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_the_same_aggregate_made_again_adds_a_sort.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~[n: x|$x._1 : y|$y->count()])->sort([ascending(~Category)])->sort([ascending(~n)])->sort([descending(~n)])\n}\n", "companies/company/chained_order_by_the_same_aggregate_made_again_adds_a_sort"), true, false);
    }

    @Test
    public void t_chained_order_by_the_same_aggregate_object_replaces_its_direction() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_the_same_aggregate_object_replaces_its_direction.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~[n: x|$x._1 : y|$y->count()])->sort([ascending(~Category)])->sort([ascending(~n)])->sort([descending(~n)])\n}\n", "companies/company/chained_order_by_the_same_aggregate_object_replaces_its_direction"), true, false);
    }

    @Test
    public void t_concat_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_a_function_of_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|(($x.name->toUpper() + '/') + $x.category->toLower()), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~[Expression])->limit(1)\n}\n", "companies/company/concat_a_function_of_a_column"), true, false);
    }

    @Test
    public void t_concat_columns_and_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_columns_and_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|((($x.name + ' (') + $x.category) + ')'), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~[Expression])->limit(2)\n}\n", "companies/company/concat_columns_and_text"), true, false);
    }

    @Test
    public void t_concat_text_before_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_text_before_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|('Company: ' + $x.name), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~[Expression])->limit(1)\n}\n", "companies/company/concat_text_before_a_column"), true, false);
    }

    @Test
    public void t_concat_two_columns_with_nothing_between() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_two_columns_with_nothing_between.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Expression: x|($x.name + $x.category)])->sort([ascending(~Id)])\n}\n", "companies/company/concat_two_columns_with_nothing_between"), true, false);
    }

    @Test
    public void t_concatenate_a_result_with_its_own_order_and_limit() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_a_result_with_its_own_order_and_limit.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[id: x|$x.id])->sort([descending(~id)])->limit(2)->concatenate(spec::Company.all()->filter(x|($x.id == 1))->project(~[id: x|$x.id]))->sort([ascending(~id)])\n}\n", "companies/company/concatenate_a_result_with_its_own_order_and_limit"), true, false);
    }

    @Test
    public void t_concatenate_all_keeps_the_duplicate_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_all_keeps_the_duplicate_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[category: x|$x.category])->concatenate(spec::Company.all()->filter(x|($x.id > 2))->project(~[category: x|$x.category]))->sort([ascending(~category)])\n}\n", "companies/company/concatenate_all_keeps_the_duplicate_rows"), true, false);
    }

    @Test
    public void t_concatenate_all_then_concatenate_removes_the_repeats_of_both() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_all_then_concatenate_removes_the_repeats_of_both.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|(($x.id > 1) && ($x.id < 4)))->project(~[id: x|$x.id]))->concatenate(spec::Company.all()->filter(x|($x.id == 3))->project(~[id: x|$x.id]))->distinct()->sort([ascending(~id)])\n}\n", "companies/company/concatenate_all_then_concatenate_removes_the_repeats_of_both"), true, false);
    }

    @Test
    public void t_concatenate_more_than_two_results() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_more_than_two_results.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id == 2))->project(~[id: x|$x.id]))->concatenate(spec::Company.all()->filter(x|($x.id == 3))->project(~[id: x|$x.id]))->sort([descending(~id)])\n}\n", "companies/company/concatenate_more_than_two_results"), true, false);
    }

    @Test
    public void t_concatenate_more_than_two_results_with_named_columns() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_more_than_two_results_with_named_columns.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[theKey: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id == 2))->project(~[theKey: x|$x.id]))->concatenate(spec::Company.all()->filter(x|($x.id == 3))->project(~[theKey: x|$x.id]))->sort([descending(~theKey)])\n}\n", "companies/company/concatenate_more_than_two_results_with_named_columns"), true, false);
    }

    @Test
    public void t_concatenate_removes_the_duplicate_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_removes_the_duplicate_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[category: x|$x.category])->concatenate(spec::Company.all()->filter(x|($x.id > 2))->project(~[category: x|$x.category]))->distinct()->sort([ascending(~category)])\n}\n", "companies/company/concatenate_removes_the_duplicate_rows"), true, false);
    }

    @Test
    public void t_concatenate_then_drop_then_take_and_drop_again() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_then_drop_then_take_and_drop_again.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id >= 3))->project(~[id: x|$x.id]))->distinct()->sort([ascending(~id)])->drop(1)->limit(3)->drop(1)\n}\n", "companies/company/concatenate_then_drop_then_take_and_drop_again"), true, false);
    }

    @Test
    public void t_concatenate_then_offset_and_limit() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_then_offset_and_limit.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id >= 3))->project(~[id: x|$x.id]))->distinct()->sort([ascending(~id)])->drop(1)->limit(3)\n}\n", "companies/company/concatenate_then_offset_and_limit"), true, false);
    }

    @Test
    public void t_concatenate_then_take_then_drop() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_then_take_then_drop.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id >= 3))->project(~[id: x|$x.id]))->distinct()->sort([ascending(~id)])->limit(4)->drop(1)\n}\n", "companies/company/concatenate_then_take_then_drop"), true, false);
    }

    @Test
    public void t_concatenate_then_take_then_slice() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_then_take_then_slice.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id >= 3))->project(~[id: x|$x.id]))->distinct()->sort([ascending(~id)])->limit(4)->slice(1, 3)\n}\n", "companies/company/concatenate_then_take_then_slice"), true, false);
    }

    @Test
    public void t_concatenate_then_take_then_sort() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concatenate_then_take_then_sort.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[id: x|$x.id])->concatenate(spec::Company.all()->filter(x|($x.id >= 3))->project(~[id: x|$x.id]))->distinct()->sort([descending(~id)])->limit(3)->sort([ascending(~id)])\n}\n", "companies/company/concatenate_then_take_then_sort"), true, false);
    }

    @Test
    public void t_constant_column_is_named_constant_by_default() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_column_is_named_constant_by_default.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Constant: x|1])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/constant_column_is_named_constant_by_default"), true, false);
    }

    @Test
    public void t_constant_column_with_a_filter_and_no_matches() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_column_with_a_filter_and_no_matches.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Nobody'))->project(~[Name: x|$x.name, X: x|'x'])\n}\n", "companies/company/constant_column_with_a_filter_and_no_matches"), false, false);
    }

    @Test
    public void t_constant_number_and_boolean_columns() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_number_and_boolean_columns.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Seven: x|7, Ratio: x|1.5, Flag: x|true])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/constant_number_and_boolean_columns"), true, false);
    }

    @Test
    public void t_constant_string_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_string_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Greeting: x|'Hello'])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/constant_string_column"), true, false);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_cosine_distance_of_each_company() {}

    @Test
    public void t_count_all() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_all.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_all"), false, false);
    }

    @Test
    public void t_count_all_counts_rows_per_group() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_all_counts_rows_per_group.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|1])->groupBy(~[Category], ~[Count: x|$x._1 : y|$y->count()])->sort([ascending(~Category)])\n}\n", "companies/company/count_all_counts_rows_per_group"), true, false);
    }

    @Test
    public void t_count_distinct_is_less_than_count_where_values_repeat() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_distinct_is_less_than_count_where_values_repeat.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.category, _1: x|$x.category])->aggregate(~['Category Count': x|$x._0 : y|$y->count(), 'Category Count Distinct': x|$x._1 : y|$y->distinct()->count()])\n}\n", "companies/company/count_distinct_is_less_than_count_where_values_repeat"), false, false);
    }

    @Test
    public void t_count_distinct_of_the_whole_result() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_distinct_of_the_whole_result.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.category])->aggregate(~['Category Count Distinct': x|$x._0 : y|$y->distinct()->count()])\n}\n", "companies/company/count_distinct_of_the_whole_result"), false, false);
    }

    @Test
    public void t_count_distinct_per_group() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_distinct_per_group.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name])->groupBy(~[Category], ~['Name Count Distinct': x|$x._1 : y|$y->distinct()->count()])->sort([ascending(~Category)])\n}\n", "companies/company/count_distinct_per_group"), true, false);
    }

    @Test
    public void t_count_distinct_with_a_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_distinct_with_a_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('Acme'))->project(~[_0: x|$x.category])->aggregate(~['Category Count Distinct': x|$x._0 : y|$y->distinct()->count()])\n}\n", "companies/company/count_distinct_with_a_filter"), false, false);
    }

    @Test
    public void t_count_finance_category() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_finance_category.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Finance'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_finance_category"), false, false);
    }

    @Test
    public void t_count_id_attribute() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_id_attribute.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Id Count': x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_id_attribute"), false, false);
    }

    @Test
    public void t_count_name_attribute() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_name_attribute.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.name])->aggregate(~['Name Count': x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_name_attribute"), false, false);
    }

    @Test
    public void t_count_name_ne_technology() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_name_ne_technology.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category != 'Technology'))->project(~[_0: x|$x.name])->aggregate(~['Name Count': x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_name_ne_technology"), false, false);
    }

    @Test
    public void t_count_name_technology_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_name_technology_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[_0: x|$x.name])->aggregate(~['Name Count': x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_name_technology_filter"), false, false);
    }

    @Test
    public void t_count_no_matches() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_no_matches.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Nonexistent'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_no_matches"), false, false);
    }

    @Test
    public void t_count_technology() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_technology.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_technology"), false, false);
    }

    @Test
    public void t_count_with_contains_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/count_with_contains_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('Corp'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/count_with_contains_filter"), false, false);
    }

    @Test
    public void t_distinct_applies_before_the_limit() throws Exception {
        LegendHarness.assertRows("companies/expected/company/distinct_applies_before_the_limit.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->distinct()->sort([ascending(~Category)])->limit(2)\n}\n", "companies/company/distinct_applies_before_the_limit"), true, false);
    }

    @Test
    public void t_distinct_keeps_rows_that_differ_in_any_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/distinct_keeps_rows_that_differ_in_any_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, Name: x|$x.name])->distinct()->sort([ascending(~Category), ascending(~Name)])->limit(3)\n}\n", "companies/company/distinct_keeps_rows_that_differ_in_any_column"), true, false);
    }

    @Test
    public void t_distinct_removes_repeated_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/distinct_removes_repeated_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->distinct()->sort([ascending(~Category)])\n}\n", "companies/company/distinct_removes_repeated_rows"), true, false);
    }

    @Test
    public void t_distinct_with_a_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/distinct_with_a_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('Acme'))->project(~[Category: x|$x.category])->distinct()->sort([ascending(~Category)])\n}\n", "companies/company/distinct_with_a_filter"), true, false);
    }

    @Test
    public void t_filter_comparing_two_expressions() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_comparing_two_expressions.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > ($x.category->length() + 1)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_comparing_two_expressions"), true, false);
    }

    @Test
    public void t_filter_on_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_a_function_of_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toUpper() == 'ACME CORP'))->project(~[Name: x|$x.name])\n}\n", "companies/company/filter_on_a_function_of_a_column"), false, false);
    }

    @Test
    public void t_filter_on_an_expression_with_another_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_an_expression_with_another_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.name->toUpper() == 'DELTA LTD') || (($x.id * 1) == 1)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_on_an_expression_with_another_filter"), true, false);
    }

    @Test
    public void t_filter_on_arithmetic() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_arithmetic.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.id * 2) >= 8))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_on_arithmetic"), true, false);
    }

    @Test
    public void t_filter_on_joined_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_joined_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|((($x.name + '/') + $x.category) == 'Beta Corp/Technology'))->project(~[Id: x|$x.id])\n}\n", "companies/company/filter_on_joined_text"), false, false);
    }

    @Test
    public void t_filter_on_the_length_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_the_length_of_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > 10))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/filter_on_the_length_of_a_column"), true, false);
    }

    @Test
    public void t_first_id_per_category() throws Exception {
        LegendHarness.assertRows("companies/expected/company/first_id_per_category.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Category: x|$x.category])->extend(over(~[Category], [ascending(~Id)]), ~'First Id': {p, w, r|$p->first($w, $r).Id})->sort([ascending(~Id)])\n}\n", "companies/company/first_id_per_category"), true, false);
    }

    @Test
    public void t_group_by_category_count() throws Exception {
        LegendHarness.assertRows("companies/expected/company/group_by_category_count.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|1])->groupBy(~[Category], ~[Count: x|$x._1 : y|$y->count()])->sort([ascending(~Category)])\n}\n", "companies/company/group_by_category_count"), true, false);
    }

    @Test
    public void t_having_a_count() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_a_count.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|1])->groupBy(~[Category], ~[Count: x|$x._1 : y|$y->count()])->filter(x|($x.Count > 1))->sort([ascending(~Category)])\n}\n", "companies/company/having_a_count"), true, false);
    }

    @Test
    public void t_having_a_sum_and_a_grouping_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_a_sum_and_a_grouping_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Sum Id': x|$x._1 : y|$y->sum()])->filter(x|($x.'Sum Id' > 3) && ($x.Category != 'Finance'))->sort([ascending(~Category)])\n}\n", "companies/company/having_a_sum_and_a_grouping_column"), true, false);
    }

    @Test
    public void t_having_on_joined_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_joined_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings(',')])->filter(x|$x.'Join Name'->contains('Gamma'))\n}\n", "companies/company/having_on_joined_text"), false, false);
    }

    @Test
    public void t_having_on_joined_text_ends_with_a_percent() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_joined_text_ends_with_a_percent.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings('%')])->filter(x|$x.'Join Name'->endsWith('td%Gamma LLC'))\n}\n", "companies/company/having_on_joined_text_ends_with_a_percent"), false, false);
    }

    @Test
    public void t_having_on_joined_text_ends_with_a_percent_that_is_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_joined_text_ends_with_a_percent_that_is_not_a_wildcard.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings('%')])->filter(x|$x.'Join Name'->endsWith('l%Gamma LLC'))\n}\n", "companies/company/having_on_joined_text_ends_with_a_percent_that_is_not_a_wildcard"), false, false);
    }

    @Test
    public void t_having_on_joined_text_has_an_underscore_as_it_is() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_joined_text_has_an_underscore_as_it_is.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings('_')])->filter(x|$x.'Join Name'->contains('d_G'))\n}\n", "companies/company/having_on_joined_text_has_an_underscore_as_it_is"), false, false);
    }

    @Test
    public void t_having_on_joined_text_has_an_underscore_that_is_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_joined_text_has_an_underscore_that_is_not_a_wildcard.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings('_')])->filter(x|$x.'Join Name'->contains('a_L'))\n}\n", "companies/company/having_on_joined_text_has_an_underscore_that_is_not_a_wildcard"), false, false);
    }

    @Test
    public void t_having_on_the_upper_case_of_joined_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/having_on_the_upper_case_of_joined_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings(',')])->filter(x|$x.'Join Name'->toUpper()->endsWith('GAMMA LLC'))\n}\n", "companies/company/having_on_the_upper_case_of_joined_text"), false, false);
    }

    @Test
    public void t_if_as_a_filter_keeps_the_rows_where_it_is_true() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_keeps_the_rows_where_it_is_true.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if(($x.category == 'Technology'), |true, |false))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "companies/company/if_as_a_filter_keeps_the_rows_where_it_is_true"), true, false);
    }

    @Test
    public void t_if_as_a_filter_on_a_condition_over_a_column_of_the_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if($x.name->startsWith('Acme'), |($x.id > 1), |($x.id > 3)))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "companies/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row"), true, false);
    }

    @Test
    public void t_if_as_a_filter_with_the_values_the_other_way_round() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_with_the_values_the_other_way_round.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if(($x.category == 'Technology'), |false, |true))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "companies/company/if_as_a_filter_with_the_values_the_other_way_round"), true, false);
    }

    @Test
    public void t_if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if(($x.category == 'Finance'), |true, |[]))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "companies/company/if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails"), true, false);
    }

    @Test
    public void t_if_chooses_between_two_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_chooses_between_two_values.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Expression: x|if(($x.category == 'Technology'), |'tech', |'other'), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])->limit(3)\n}\n", "companies/company/if_chooses_between_two_values"), true, false);
    }

    @Test
    public void t_if_nests_for_several_cases() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_nests_for_several_cases.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id < 2), |'low', |if(($x.id < 4), |'mid', |'high')), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "companies/company/if_nests_for_several_cases"), true, false);
    }

    @Test
    public void t_if_with_a_combined_condition() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_a_combined_condition.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if((($x.category == 'Technology') || ($x.id == 5)), |'yes', |'no'), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "companies/company/if_with_a_combined_condition"), true, false);
    }

    @Test
    public void t_if_with_columns_as_the_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_columns_as_the_values.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 3), |$x.name, |$x.category), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "companies/company/if_with_columns_as_the_values"), true, false);
    }

    @Test
    public void t_if_with_numbers_as_the_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_numbers_as_the_values.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if($x.name->startsWith('Acme'), |1, |0), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "companies/company/if_with_numbers_as_the_values"), true, false);
    }

    @Test
    public void t_if_without_otherwise_is_missing_where_the_condition_fails() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_without_otherwise_is_missing_where_the_condition_fails.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.category == 'Finance'), |'F', |[]), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "companies/company/if_without_otherwise_is_missing_where_the_condition_fails"), true, false);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_inner_product_of_each_company() {}

    @Test
    public void t_integer_power_is_an_integer() throws Exception {
        LegendHarness.assertRows("companies/expected/company/integer_power_is_an_integer.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, 'Power Id': x|$x.id->pow(2)])->sort([ascending(~Id)])\n}\n", "companies/company/integer_power_is_an_integer"), true, false);
    }

    @Test
    public void t_join_descending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/join_descending.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([descending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings('|')])->sort([ascending(~Category)])\n}\n", "companies/company/join_descending"), true, false);
    }

    @Test
    public void t_join_of_the_whole_result() throws Exception {
        LegendHarness.assertRows("companies/expected/company/join_of_the_whole_result.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.category, _o0: x|$x.id])->sort([ascending(~_o0)])->aggregate(~['Join Category': x|$x._0 : y|$y->joinStrings('/')])\n}\n", "companies/company/join_of_the_whole_result"), false, false);
    }

    @Test
    public void t_join_per_group_in_an_order() throws Exception {
        LegendHarness.assertRows("companies/expected/company/join_per_group_in_an_order.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings(', ')])->sort([ascending(~Category)])\n}\n", "companies/company/join_per_group_in_an_order"), true, false);
    }

    @Test
    public void t_join_without_an_order_joins_every_value() throws Exception {
        LegendHarness.assertRows("companies/expected/company/join_without_an_order_joins_every_value.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Manufacturing'))->project(~[Category: x|$x.category, _1: x|$x.name])->groupBy(~[Category], ~['Join Name': x|$x._1 : y|$y->joinStrings(',')])\n}\n", "companies/company/join_without_an_order_joins_every_value"), false, false);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_l2_distance_of_each_company() {}

    @Test
    public void t_last_id_per_category() throws Exception {
        LegendHarness.assertRows("companies/expected/company/last_id_per_category.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Category: x|$x.category])->extend(over(~[Category], [ascending(~Id)]), ~'Last Id': {p, w, r|$p->last($w, $r).Id})->sort([ascending(~Id)])\n}\n", "companies/company/last_id_per_category"), true, false);
    }

    @Test
    public void t_limit_one() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_one.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/limit_one"), true, false);
    }

    @Test
    public void t_limit_three() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_three.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(3)\n}\n", "companies/company/limit_three"), true, false);
    }

    @Test
    public void t_limit_two_by_name() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_two_by_name.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/limit_two_by_name"), true, false);
    }

    @Test
    public void t_limit_with_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_with_filter.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/limit_with_filter"), true, false);
    }

    @Test
    @Ignore("a regex search: Pure's matches needs the whole text to match, and it has no function that finds a pattern in a part of it")
    public void t_matches_a_regular_expression_anywhere_in_the_text() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_cosine_distance_is_the_closest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_inner_product_is_the_largest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_l2_distance_is_the_closest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_in_each_category_is_a_rank_within_the_category() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_of_the_rows_a_filter_leaves() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_puts_a_company_with_no_embedding_last() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_with_its_distance_selected() {}

    @Test
    public void t_negate_a_full_match() throws Exception {
        LegendHarness.assertRows("companies/expected/company/negate_a_full_match.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->matches('Acme .*')))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/negate_a_full_match"), true, false);
    }

    @Test
    @Ignore("a regex search: Pure's matches needs the whole text to match, and it has no function that finds a pattern in a part of it")
    public void t_negate_a_regular_expression_match() {}

    @Test
    public void t_negate_a_string_test_with_a_tilde() throws Exception {
        LegendHarness.assertRows("companies/expected/company/negate_a_string_test_with_a_tilde.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->startsWith('Acme')))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/negate_a_string_test_with_a_tilde"), true, false);
    }

    @Test
    public void t_not_equal_on_an_expression() throws Exception {
        LegendHarness.assertRows("companies/expected/company/not_equal_on_an_expression.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toLower() != 'acme corp'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(2)\n}\n", "companies/company/not_equal_on_an_expression"), true, false);
    }

    @Test
    public void t_offset_applies_after_distinct() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_applies_after_distinct.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->distinct()->sort([ascending(~Category)])->drop(1)->limit(1)\n}\n", "companies/company/offset_applies_after_distinct"), true, false);
    }

    @Test
    public void t_offset_past_the_end_is_empty() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_past_the_end_is_empty.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(10)\n}\n", "companies/company/offset_past_the_end_is_empty"), true, false);
    }

    @Test
    public void t_offset_skips_the_first_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_skips_the_first_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(2)\n}\n", "companies/company/offset_skips_the_first_rows"), true, false);
    }

    @Test
    public void t_offset_then_limit_is_a_page() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_then_limit_is_a_page.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(1)->limit(2)\n}\n", "companies/company/offset_then_limit_is_a_page"), true, false);
    }

    @Test
    public void t_offset_zero_changes_nothing() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_zero_changes_nothing.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->drop(0)->limit(2)\n}\n", "companies/company/offset_zero_changes_nothing"), true, false);
    }

    @Test
    public void t_population_standard_deviation() throws Exception {
        LegendHarness.assertRows("companies/expected/company/population_standard_deviation.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 3]))->project(~[_0: x|$x.id])->aggregate(~['Std Id': x|$x._0 : y|$y->stdDevPopulation()])\n}\n", "companies/company/population_standard_deviation"), false, false);
    }

    @Test
    public void t_population_variance() throws Exception {
        LegendHarness.assertRows("companies/expected/company/population_variance.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 3]))->project(~[_0: x|$x.id])->aggregate(~['Var Id': x|$x._0 : y|$y->variancePopulation()])\n}\n", "companies/company/population_variance"), false, false);
    }

    @Test
    public void t_qcut_two_buckets() throws Exception {
        LegendHarness.assertRows("companies/expected/company/qcut_two_buckets.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~Quantile: {p, w, r|$p->ntile($r, 2)})->sort([ascending(~Id)])\n}\n", "companies/company/qcut_two_buckets"), true, false);
    }

    @Test
    public void t_rank_dense_with_partition_by_category() throws Exception {
        LegendHarness.assertRows("companies/expected/company/rank_dense_with_partition_by_category.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over(~[Category], [ascending(~Id)]), ~'Dense Rank': {p, w, r|$p->denseRank($w, $r)})->sort([ascending(~Id)])\n}\n", "companies/company/rank_dense_with_partition_by_category"), true, false);
    }

    @Test
    public void t_rank_method_first() throws Exception {
        LegendHarness.assertRows("companies/expected/company/rank_method_first.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~'Row Number': {p, w, r|$p->rowNumber($r)})->sort([ascending(~Id)])\n}\n", "companies/company/rank_method_first"), true, false);
    }

    @Test
    public void t_rank_min_by_id() throws Exception {
        LegendHarness.assertRows("companies/expected/company/rank_min_by_id.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~Rank: {p, w, r|$p->rank($w, $r)})->sort([ascending(~Id)])\n}\n", "companies/company/rank_min_by_id"), true, false);
    }

    @Test
    public void t_rank_pct() throws Exception {
        LegendHarness.assertRows("companies/expected/company/rank_pct.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~'Percent Rank': {p, w, r|$p->percentRank($w, $r)})->sort([ascending(~Id)])\n}\n", "companies/company/rank_pct"), true, false);
    }

    @Test
    public void t_rank_pct_method_max() throws Exception {
        LegendHarness.assertRows("companies/expected/company/rank_pct_method_max.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~'Cume Dist': {p, w, r|$p->cumulativeDistribution($w, $r)})->sort([ascending(~Id)])\n}\n", "companies/company/rank_pct_method_max"), true, false);
    }

    @Test
    public void t_sample_variance() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sample_variance.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 3]))->project(~[_0: x|$x.id])->aggregate(~['Var Id': x|$x._0 : y|$y->varianceSample()])\n}\n", "companies/company/sample_variance"), false, false);
    }

    @Test
    public void t_shift_lag_second_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/shift_lag_second_row.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~'Lag Id': {p, w, r|$p->lag($r).Id})->sort([ascending(~Id)])\n}\n", "companies/company/shift_lag_second_row"), true, false);
    }

    @Test
    public void t_shift_lead_last_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/shift_lead_last_row.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->extend(over([ascending(~Id)]), ~'Lead Id': {p, w, r|$p->lead($r).Id})->sort([ascending(~Id)])\n}\n", "companies/company/shift_lead_last_row"), true, false);
    }

    @Test
    public void t_slice_is_start_up_to_stop() throws Exception {
        LegendHarness.assertRows("companies/expected/company/slice_is_start_up_to_stop.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->slice(1, 4)\n}\n", "companies/company/slice_is_start_up_to_stop"), true, false);
    }

    @Test
    public void t_slice_the_result_of_a_function() throws Exception {
        LegendHarness.assertRows("companies/expected/company/slice_the_result_of_a_function.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Left Lower Name': x|$x.name->toLower()->left(4), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~['Left Lower Name'])->limit(1)\n}\n", "companies/company/slice_the_result_of_a_function"), true, false);
    }

    @Test
    public void t_smallest_and_largest_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/smallest_and_largest_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.name, _1: x|$x.name])->aggregate(~['Min Name': x|$x._0 : y|$y->min(), 'Max Name': x|$x._1 : y|$y->max()])\n}\n", "companies/company/smallest_and_largest_text"), false, false);
    }

    @Test
    public void t_sort_by_a_concat_descending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_a_concat_descending.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, _s0: x|(($x.name + '/') + $x.category)])->sort([descending(~_s0)])->select(~[Id])\n}\n", "companies/company/sort_by_a_concat_descending"), true, false);
    }

    @Test
    public void t_sort_by_a_function_of_a_column_descending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_a_function_of_a_column_descending.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, _s0: x|$x.name->toUpper()])->sort([descending(~_s0)])->select(~[Id])\n}\n", "companies/company/sort_by_a_function_of_a_column_descending"), true, false);
    }

    @Test
    public void t_sort_by_an_aggregate_ascending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_an_aggregate_ascending.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Id Count': x|$x._1 : y|$y->count()])->sort([ascending(~'Id Count'), descending(~Category)])\n}\n", "companies/company/sort_by_an_aggregate_ascending"), true, false);
    }

    @Test
    public void t_sort_by_an_aggregate_descending_then_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_an_aggregate_descending_then_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Id Count': x|$x._1 : y|$y->count()])->sort([descending(~'Id Count'), ascending(~Category)])\n}\n", "companies/company/sort_by_an_aggregate_descending_then_a_column"), true, false);
    }

    @Test
    public void t_sort_by_category_asc_name_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_category_asc_name_asc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Category), ascending(~Name)])\n}\n", "companies/company/sort_by_category_asc_name_asc"), true, false);
    }

    @Test
    public void t_sort_by_category_asc_name_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_category_asc_name_desc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Category), descending(~Name)])\n}\n", "companies/company/sort_by_category_asc_name_desc"), true, false);
    }

    @Test
    public void t_sort_by_id_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_id_asc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/sort_by_id_asc"), true, false);
    }

    @Test
    public void t_sort_by_id_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_id_desc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Id)])\n}\n", "companies/company/sort_by_id_desc"), true, false);
    }

    @Test
    public void t_sort_by_name_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_name_asc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/sort_by_name_asc"), true, false);
    }

    @Test
    public void t_sort_by_name_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_name_desc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([descending(~Name)])\n}\n", "companies/company/sort_by_name_desc"), true, false);
    }

    @Test
    public void t_sort_filter_technology_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_filter_technology_asc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/sort_filter_technology_asc"), true, false);
    }

    @Test
    public void t_starts_with_on_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/starts_with_on_a_function_of_a_column.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->toUpper()->startsWith('ACME'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/starts_with_on_a_function_of_a_column"), true, false);
    }

    @Test
    public void t_string_category_ne_technology() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_category_ne_technology.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category != 'Technology'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/string_category_ne_technology"), false, false);
    }

    @Test
    public void t_string_category_starts_with_fin() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_category_starts_with_fin.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->startsWith('Fin'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_category_starts_with_fin"), true, false);
    }

    @Test
    public void t_string_contains_acme() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_contains_acme.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('Acme'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_contains_acme"), true, false);
    }

    @Test
    public void t_string_contains_corp() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_contains_corp.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('Corp'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_contains_corp"), true, false);
    }

    @Test
    public void t_string_ends_with_corp() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_ends_with_corp.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('Corp'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_ends_with_corp"), true, false);
    }

    @Test
    public void t_string_ends_with_llc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_ends_with_llc.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('LLC'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_ends_with_llc"), false, false);
    }

    @Test
    public void t_string_eq_exact_match() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_eq_exact_match.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Acme Corp'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_eq_exact_match"), false, false);
    }

    @Test
    public void t_string_eq_operator() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_eq_operator.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Acme Corp'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_eq_operator"), false, false);
    }

    @Test
    public void t_string_is_in() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_is_in.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->in(['Acme Corp', 'Gamma LLC']))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_is_in"), true, false);
    }

    @Test
    public void t_string_is_not_in() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_is_not_in.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->in(['Acme Corp', 'Acme Industries', 'Gamma LLC'])))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_is_not_in"), true, false);
    }

    @Test
    public void t_string_ne_excludes_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_ne_excludes_row.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name != 'Acme Corp'))->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "companies/company/string_ne_excludes_row"), false, false);
    }

    @Test
    public void t_string_starts_with_acme() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_starts_with_acme.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('Acme'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_starts_with_acme"), true, false);
    }

    @Test
    public void t_sum_of_a_conditional_per_group() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sum_of_a_conditional_per_group.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|if(($x.category == 'Technology'), |5.0, |1.0)])->groupBy(~[Category], ~[Profit: x|$x._1 : y|$y->sum()])->sort([ascending(~Category)])\n}\n", "companies/company/sum_of_a_conditional_per_group"), true, false);
    }

    @Test
    public void t_sum_of_a_constant_counts_the_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sum_of_a_constant_counts_the_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|1])->aggregate(~['Sum Expression': x|$x._0 : y|$y->sum()])\n}\n", "companies/company/sum_of_a_constant_counts_the_rows"), false, false);
    }

    @Test
    public void t_sum_of_arithmetic() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sum_of_arithmetic.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|($x.id * 2)])->aggregate(~['Sum Expression': x|$x._0 : y|$y->sum()])\n}\n", "companies/company/sum_of_arithmetic"), false, false);
    }

    @Test
    public void t_text_functions_chain() throws Exception {
        LegendHarness.assertRows("companies/expected/company/text_functions_chain.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Length Upper Name': x|$x.name->toUpper()->length(), _s0: x|$x.name])->sort([ascending(~_s0)])->select(~['Length Upper Name'])->limit(2)\n}\n", "companies/company/text_functions_chain"), true, false);
    }

    @Test
    public void t_the_highest_three_are_the_first_of_a_descending_order() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_highest_three_are_the_first_of_a_descending_order.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Id)])->limit(3)\n}\n", "companies/company/the_highest_three_are_the_first_of_a_descending_order"), true, false);
    }

    @Test
    public void t_the_lowest_three_in_a_descending_order() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_lowest_three_in_a_descending_order.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[id: x|$x.id])->sort([ascending(~id)])->limit(3)->sort([descending(~id)])\n}\n", "companies/company/the_lowest_three_in_a_descending_order"), true, false);
    }

    @Test
    public void t_the_type_of_a_power_of_an_integer() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_type_of_a_power_of_an_integer.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 4]))->project(~[Id: x|$x.id, to_zero: x|$x.id->pow(0), to_minus_one: x|$x.id->pow((-1)), to_a_half: x|$x.id->pow(0.5), abs_squared: x|$x.id->abs()->pow(2), mod_squared: x|$x.id->mod(3)->pow(2), length_squared: x|$x.name->length()->pow(2), sqrt_squared: x|$x.id->sqrt()->pow(2)])->sort([ascending(~Id)])\n}\n", "companies/company/the_type_of_a_power_of_an_integer"), true, false);
    }

    @Test
    public void t_the_type_of_a_power_of_the_ceil_and_floor_of_an_integer() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_type_of_a_power_of_the_ceil_and_floor_of_an_integer.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 4]))->project(~[Id: x|$x.id, ceil: x|$x.id->ceiling(), floor: x|$x.id->floor(), ceil_squared: x|$x.id->ceiling()->pow(2), floor_squared: x|$x.id->floor()->pow(2)])->sort([ascending(~Id)])\n}\n", "companies/company/the_type_of_a_power_of_the_ceil_and_floor_of_an_integer"), true, false);
    }

    @Test
    public void t_the_upper_case_of_joined_text_in_a_select() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_upper_case_of_joined_text_in_a_select.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name, _o0: x|$x.name])->sort([ascending(~_o0)])->groupBy(~[Category], ~[names: x|$x._1 : y|$y->joinStrings(',')->toUpper()])->sort([ascending(~Category)])\n}\n", "companies/company/the_upper_case_of_joined_text_in_a_select"), true, false);
    }

    @Test
    public void t_two_counts_compared_in_a_select_are_compared_with_a_plain_equals() throws Exception {
        LegendHarness.assertRows("companies/expected/company/two_counts_compared_in_a_select_are_compared_with_a_plain_equals.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.name])->groupBy(~[Category], ~['all distinct': x|$x._1 : y|($y->distinct()->count() == $y->count())])->sort([ascending(~Category)])\n}\n", "companies/company/two_counts_compared_in_a_select_are_compared_with_a_plain_equals"), true, false);
    }

    @Test
    public void t_without_distinct_rows_repeat() throws Exception {
        LegendHarness.assertRows("companies/expected/company/without_distinct_rows_repeat.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->sort([ascending(~Category)])\n}\n", "companies/company/without_distinct_rows_repeat"), true, false);
    }
}
