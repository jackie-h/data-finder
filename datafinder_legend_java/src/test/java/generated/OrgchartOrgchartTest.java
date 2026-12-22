package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart: do not edit.
public class OrgchartOrgchartTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_column_renamed_by_extend_and_select_is_in_one_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_column_renamed_by_extend_and_select_is_in_one_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['First Name': x|$x.name])->extend(~['First Name': r|$r.firstName])->select(~['First Name'])->sort([ascending(~'First Name')])\n}\n", "orgchart/orgchart/a_column_renamed_by_extend_and_select_is_in_one_select"), true, false);
    }

    @Test
    public void t_a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[id: x|$x.id, big: x|($x.id > 2)])->extend(~[listed: r|$r.big->in([true])])->sort([ascending(~id)])\n}\n", "orgchart/orgchart/a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select"), true, false);
    }

    @Test
    public void t_a_comparison_with_a_missing_value_is_false() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_comparison_with_a_missing_value_is_false.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, Expression: x|($x.manager.name == 'Alice'), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])\n}\n", "orgchart/orgchart/a_comparison_with_a_missing_value_is_false"), true, false);
    }

    @Test
    public void t_a_condition_on_a_related_column_as_a_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_condition_on_a_related_column_as_a_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, Expression: x|$x.manager.name->isEmpty(), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])\n}\n", "orgchart/orgchart/a_condition_on_a_related_column_as_a_column"), true, false);
    }

    @Test
    public void t_a_filter_of_a_filter_is_one_where() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_filter_of_a_filter_is_one_where.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->filter(r|($r.employeeName != 'Bob'))->filter(r|($r.employeeName != 'Dave'))->sort([ascending(~employeeName)])\n}\n", "orgchart/orgchart/a_filter_of_a_filter_is_one_where"), true, false);
    }

    @Test
    public void t_a_filter_of_a_result_is_in_its_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_filter_of_a_result_is_in_its_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->filter(r|($r.employeeName != 'Bob'))->sort([ascending(~employeeName)])\n}\n", "orgchart/orgchart/a_filter_of_a_result_is_in_its_select"), true, false);
    }

    @Test
    public void t_a_filter_on_a_window_column_is_still_over_the_select_that_made_it() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_filter_on_a_window_column_is_still_over_the_select_that_made_it.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name, id: x|$x.id])->extend(~newest: {p, w, r|$r.id} : y|$y->max())->filter(r|($r.id == $r.newest))->sort([ascending(~employeeName)])\n}\n", "orgchart/orgchart/a_filter_on_a_window_column_is_still_over_the_select_that_made_it"), true, false);
    }

    @Test
    public void t_a_filter_on_an_aggregate_is_over_the_select_that_made_it() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_filter_on_an_aggregate_is_over_the_select_that_made_it.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[total: x|$x.id])->aggregate(~[total: r|$r.id : y|$y->sum()])->filter(r|($r.total > 5))\n}\n", "orgchart/orgchart/a_filter_on_an_aggregate_is_over_the_select_that_made_it"), false, false);
    }

    @Test
    public void t_a_result_is_ordered_by_a_column_of_the_result_it_was_made_from() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_result_is_ordered_by_a_column_of_the_result_it_was_made_from.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->distinct()->sort([descending(~employeeName)])\n}\n", "orgchart/orgchart/a_result_is_ordered_by_a_column_of_the_result_it_was_made_from"), true, false);
    }

    @Test
    public void t_a_result_is_ordered_by_a_column_that_is_a_constant() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_result_is_ordered_by_a_column_that_is_a_constant.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[name: x|$x.name, greeting: x|'Hello'])->sort([ascending(~greeting), descending(~name)])\n}\n", "orgchart/orgchart/a_result_is_ordered_by_a_column_that_is_a_constant"), true, false);
    }

    @Test
    public void t_a_select_of_the_columns_of_a_result_is_in_its_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_select_of_the_columns_of_a_result_is_in_its_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[size: x|$x.name, employeeName: x|$x.id])->extend(~[size: r|$r.employeeName->length()])->select(~[size, employeeName])->sort([ascending(~size), ascending(~employeeName)])\n}\n", "orgchart/orgchart/a_select_of_the_columns_of_a_result_is_in_its_select"), true, false);
    }

    @Test
    public void t_a_step_is_ordered_by_a_column_of_the_result_before_it() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_step_is_ordered_by_a_column_of_the_result_before_it.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->limit(3)->filter(r|($r.employeeName != 'Bob'))->sort([descending(~employeeName)])\n}\n", "orgchart/orgchart/a_step_is_ordered_by_a_column_of_the_result_before_it"), true, false);
    }

    @Test
    public void t_a_step_keeps_the_name_a_column_was_given() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/a_step_keeps_the_name_a_column_was_given.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->distinct()->extend(~[size: r|$r.employeeName->length()])->filter(r|($r.size > 4))->select(~[employeeName, size])->sort([ascending(~employeeName)])\n}\n", "orgchart/orgchart/a_step_keeps_the_name_a_column_was_given"), true, false);
    }

    @Test
    public void t_abs_of_a_negative_integer_zero_and_a_positive_integer() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/abs_of_a_negative_integer_zero_and_a_positive_integer.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~[negative: x|(-2)->abs(), zero: x|0->abs(), positive: x|2->abs()])\n}\n", "orgchart/orgchart/abs_of_a_negative_integer_zero_and_a_positive_integer"), false, false);
    }

    @Test
    public void t_alias_names_a_column_reached_through_an_association() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/alias_names_a_column_reached_through_an_association.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Bob'))->project(~[Employee: x|$x.name, Boss: x|$x.manager.name])\n}\n", "orgchart/orgchart/alias_names_a_column_reached_through_an_association"), false, false);
    }

    @Test
    public void t_all_employees() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/all_employees.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/all_employees"), true, false);
    }

    @Test
    public void t_an_aggregate_of_a_filtered_result_is_in_one_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/an_aggregate_of_a_filtered_result_is_in_one_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[small: x|$x.name, total: x|$x.id])->filter(r|($r.employeeName != 'Dave'))->extend(~[small: r|($r.id < 3)])->groupBy(~[small], ~[total: r|$r.id : y|$y->sum()])->sort([ascending(~small)])\n}\n", "orgchart/orgchart/an_aggregate_of_a_filtered_result_is_in_one_select"), true, false);
    }

    @Test
    public void t_an_aggregate_of_the_whole_result_is_in_one_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/an_aggregate_of_the_whole_result_is_in_one_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[id: x|$x.id])->filter(r|($r.id > 1))->aggregate(~[total: r|$r.id : y|$y->sum(), n: r|$r.id : y|$y->count()])\n}\n", "orgchart/orgchart/an_aggregate_of_the_whole_result_is_in_one_select"), false, false);
    }

    @Test
    public void t_an_extend_and_a_filter_on_the_column_it_made_are_in_one_select() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/an_extend_and_a_filter_on_the_column_it_made_are_in_one_select.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->extend(~[size: r|$r.employeeName->length()])->filter(r|(($r.size > 4)) && (($r.employeeName != 'Alice')))->sort([ascending(~employeeName)])\n}\n", "orgchart/orgchart/an_extend_and_a_filter_on_the_column_it_made_are_in_one_select"), true, false);
    }

    @Test
    public void t_an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, manager: x|$x.manager.id, filled: x|if($x.manager.id->isEmpty(), |0, |$x.manager.id), next: x|($x.manager.id + 1), abs: x|$x.manager.id->abs(), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, manager, filled, next, abs])\n}\n", "orgchart/orgchart/an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing"), true, false);
    }

    @Test
    public void t_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/an_ordering_of_an_optional_navigation_does_not_match_a_missing_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.manager.id > 1))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart/an_ordering_of_an_optional_navigation_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_asin_and_acos_of_an_integer_modulo_two() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/asin_and_acos_of_an_integer_modulo_two.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, odd: x|$x.id->mod(2), asin: x|$x.id->mod(2)->asin(), acos: x|$x.id->mod(2)->acos()])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/asin_and_acos_of_an_integer_modulo_two"), true, true);
    }

    @Test
    public void t_average_deviation_and_variance_of_the_integer_ids() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/average_deviation_and_variance_of_the_integer_ids.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.id, _1: x|$x.id, _2: x|$x.id, _3: x|$x.id, _4: x|$x.id])->aggregate(~[average: x|$x._0 : y|$y->average(), std: x|$x._1 : y|$y->stdDevSample(), var: x|$x._2 : y|$y->varianceSample(), std_population: x|$x._3 : y|$y->stdDevPopulation(), var_population: x|$x._4 : y|$y->variancePopulation()])\n}\n", "orgchart/orgchart/average_deviation_and_variance_of_the_integer_ids"), false, true);
    }

    @Test
    public void t_ceil_and_floor_of_an_integer_are_the_integer() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/ceil_and_floor_of_an_integer_are_the_integer.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, ceil: x|$x.id->ceiling(), floor: x|$x.id->floor()])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/ceil_and_floor_of_an_integer_are_the_integer"), true, false);
    }

    @Test
    public void t_chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name])->sort([descending(~Name)])->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart/chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts"), true, false);
    }

    @Test
    public void t_concat_with_a_missing_part_is_missing() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/concat_with_a_missing_part_is_missing.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Expression: x|(($x.name + ' reports to ') + $x.manager.name), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Expression])\n}\n", "orgchart/orgchart/concat_with_a_missing_part_is_missing"), true, false);
    }

    @Test
    public void t_distinct_after_an_order_is_in_the_select_that_orders() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/distinct_after_an_order_is_in_the_select_that_orders.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[employeeName: x|$x.name])->sort([descending(~employeeName)])->distinct()\n}\n", "orgchart/orgchart/distinct_after_an_order_is_in_the_select_that_orders"), true, false);
    }

    @Test
    public void t_division_of_an_integer_is_a_double() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/division_of_an_integer_is_a_double.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, half: x|($x.id / 2), seven_over: x|(7 / $x.id)])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/division_of_an_integer_is_a_double"), true, true);
    }

    @Test
    public void t_fill_null_leaves_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/fill_null_leaves_a_value_that_is_there.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Bob'))->project(~['Fill Null Name': x|if($x.name->isEmpty(), |'nobody', |$x.name)])\n}\n", "orgchart/orgchart/fill_null_leaves_a_value_that_is_there"), false, false);
    }

    @Test
    public void t_fill_null_replaces_a_missing_manager() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/fill_null_replaces_a_missing_manager.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Fill Null Manager Name': x|if($x.manager.name->isEmpty(), |'nobody', |$x.manager.name), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, 'Fill Null Manager Name'])\n}\n", "orgchart/orgchart/fill_null_replaces_a_missing_manager"), true, false);
    }

    @Test
    public void t_filter_by_manager_alice() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/filter_by_manager_alice.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.manager.name == 'Alice'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "orgchart/orgchart/filter_by_manager_alice"), true, false);
    }

    @Test
    public void t_filter_by_manager_bob() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/filter_by_manager_bob.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.manager.name == 'Bob'))->project(~[Name: x|$x.name])\n}\n", "orgchart/orgchart/filter_by_manager_bob"), false, false);
    }

    @Test
    public void t_filter_on_a_function_of_a_related_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/filter_on_a_function_of_a_related_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.manager.name->toUpper() == 'ALICE'))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart/filter_on_a_function_of_a_related_column"), true, false);
    }

    @Test
    public void t_if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|if(($x.manager.name == 'Alice'), |true, |false))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart/if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out"), true, false);
    }

    @Test
    public void t_if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|if(($x.manager.name == 'Alice'), |false, |true))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart/if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise"), true, false);
    }

    @Test
    public void t_if_on_a_related_column_with_a_fallback() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/if_on_a_related_column_with_a_fallback.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, Expression: x|if($x.manager.name->isEmpty(), |'top', |$x.manager.name), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])\n}\n", "orgchart/orgchart/if_on_a_related_column_with_a_fallback"), true, false);
    }

    @Test
    public void t_if_whose_condition_is_missing_takes_otherwise() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/if_whose_condition_is_missing_takes_otherwise.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, Expression: x|if(($x.manager.name == 'Alice'), |'alice', |'other'), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, Expression])\n}\n", "orgchart/orgchart/if_whose_condition_is_missing_takes_otherwise"), true, false);
    }

    @Test
    public void t_manager_name_for_bob() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/manager_name_for_bob.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Bob'))->project(~[Name: x|$x.name, 'Manager Name': x|$x.manager.name])\n}\n", "orgchart/orgchart/manager_name_for_bob"), false, false);
    }

    @Test
    public void t_manager_name_for_dave() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/manager_name_for_dave.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Dave'))->project(~[Name: x|$x.name, 'Manager Name': x|$x.manager.name])\n}\n", "orgchart/orgchart/manager_name_for_dave"), false, false);
    }

    @Test
    public void t_mod_of_integers_of_each_sign_is_never_negative() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/mod_of_integers_of_each_sign_is_never_negative.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~[both_positive: x|7->mod(3), negative_dividend: x|(-7)->mod(3), negative_divisor: x|7->mod((-3)), both_negative: x|(-7)->mod((-3))])\n}\n", "orgchart/orgchart/mod_of_integers_of_each_sign_is_never_negative"), false, false);
    }

    @Test
    public void t_not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|!(($x.manager.id > 1)))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart/not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_power_of_a_negative_integer_is_negative_to_an_odd_power() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/power_of_a_negative_integer_is_negative_to_an_odd_power.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~[squared: x|(-3)->pow(2), cubed: x|(-3)->pow(3), zeroth: x|(-3)->pow(0)])\n}\n", "orgchart/orgchart/power_of_a_negative_integer_is_negative_to_an_odd_power"), false, false);
    }

    @Test
    public void t_quantiles_of_the_integer_ids() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/quantiles_of_the_integer_ids.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.id, _1: x|$x.id, _2: x|$x.id, _3: x|$x.id])->aggregate(~[median: x|$x._0 : y|$y->percentile(0.5, true, true), lower_quartile: x|$x._1 : y|$y->percentile(0.25, true, true), p90: x|$x._2 : y|$y->percentile(0.9, true, true), nearest_median: x|$x._3 : y|$y->percentile(0.5, true, false)])\n}\n", "orgchart/orgchart/quantiles_of_the_integer_ids"), false, true);
    }

    @Test
    public void t_round_of_an_integer_to_the_tens() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/round_of_an_integer_to_the_tens.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~[five: x|5->round((-1)), fifteen: x|15->round((-1)), fourteen: x|14->round((-1)), minus_five: x|(-5)->round((-1)), minus_fifteen: x|(-15)->round((-1))])\n}\n", "orgchart/orgchart/round_of_an_integer_to_the_tens"), false, false);
    }

    @Test
    public void t_sqrt_exp_and_log_of_an_integer() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/sqrt_exp_and_log_of_an_integer.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, root: x|$x.id->sqrt(), exp: x|$x.id->exp(), log: x|$x.id->log()])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/sqrt_exp_and_log_of_an_integer"), true, true);
    }

    @Test
    public void t_the_manager_of_a_manager() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/the_manager_of_a_manager.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Dave'))->project(~[Name: x|$x.name, 'Manager Manager Name': x|$x.manager.manager.name])\n}\n", "orgchart/orgchart/the_manager_of_a_manager"), false, false);
    }

    @Test
    public void t_trigonometric_functions_of_an_integer() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart/trigonometric_functions_of_an_integer.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, sin: x|$x.id->sin(), cos: x|$x.id->cos(), tan: x|$x.id->tan(), atan: x|$x.id->atan(), atan2: x|atan2($x.id, 2)])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart/trigonometric_functions_of_an_integer"), true, true);
    }
}
