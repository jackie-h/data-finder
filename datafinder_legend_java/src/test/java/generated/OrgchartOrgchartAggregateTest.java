package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_aggregate: do not edit.
public class OrgchartOrgchartAggregateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_constant_beside_an_aggregate_is_not_grouped() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/a_constant_beside_an_aggregate_is_not_grouped.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, seven: x|7, _2: x|$x.id])->groupBy(~['Manager Name', seven], ~[employees: x|$x._2 : y|$y->count()])->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate/a_constant_beside_an_aggregate_is_not_grouped"), true);
    }

    @Test
    @Ignore("windows beside aggregates")
    public void t_a_window_function_beside_an_aggregate_is_not_grouped() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_aggregate_of_an_aggregate_alone_covers_every_employee() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_aggregate_of_an_aggregate_of_an_expression_covers_every_employee() {}

    @Test
    public void t_aggregate_over_a_to_one_association_groups_by_the_plain_columns() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/aggregate_over_a_to_one_association_groups_by_the_plain_columns.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, _1: x|$x.id])->groupBy(~['Manager Name'], ~['Count Id': x|$x._1 : y|$y->count()])->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate/aggregate_over_a_to_one_association_groups_by_the_plain_columns"), true);
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_an_aggregate_of_the_reports_beside_an_aggregate_of_an_aggregate_of_them() {}

    @Test
    public void t_an_aggregate_over_a_to_one_step_alone_is_one_row() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/an_aggregate_over_a_to_one_step_alone_is_one_row.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.manager.id])->aggregate(~[with_a_manager: x|$x._0 : y|$y->count()])\n}\n", "orgchart/orgchart_aggregate/an_aggregate_over_a_to_one_step_alone_is_one_row"), false);
    }

    @Test
    public void t_an_aggregate_over_a_to_one_step_beside_a_plain_column_is_not_grouped_by_the_key() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/an_aggregate_over_a_to_one_step_beside_a_plain_column_is_not_grouped_by_the_key.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, _1: x|$x.manager.id])->groupBy(~[Name], ~[managers: x|$x._1 : y|$y->count()])->sort([ascending(~Name)])\n}\n", "orgchart/orgchart_aggregate/an_aggregate_over_a_to_one_step_beside_a_plain_column_is_not_grouped_by_the_key"), true);
    }

    @Test
    public void t_an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[manager: x|$x.manager.name->toUpper(), _1: x|$x.id])->groupBy(~[manager], ~[average_id: x|$x._1 : y|$y->average()])->sort([ascending(~'Upper Manager Name')])\n}\n", "orgchart/orgchart_aggregate/an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression"), true);
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_average_of_the_counts_of_the_reports_by_manager() {}

    @Test
    public void t_count_of_reports_alone_is_still_for_each_employee() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/count_of_reports_alone_is_still_for_each_employee.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id])->aggregate(~['Count Employees Id': x|$x._0 : y|$y->count()])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_aggregate/count_of_reports_alone_is_still_for_each_employee"), true);
    }

    @Test
    public void t_count_of_reports_for_each_employee() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/count_of_reports_for_each_employee.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, _1: x|$x.employees.id])->groupBy(~[Name], ~['Count Employees Id': x|$x._1 : y|$y->count()])->sort([ascending(~Name)])\n}\n", "orgchart/orgchart_aggregate/count_of_reports_for_each_employee"), true);
    }

    @Test
    public void t_explicit_group_by_is_used_as_given() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/explicit_group_by_is_used_as_given.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, _1: x|$x.id])->groupBy(~['Manager Name'], ~['Count Id': x|$x._1 : y|$y->count()])->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate/explicit_group_by_is_used_as_given"), true);
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_filter_by_the_count_of_the_reports_with_another_condition() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_filter_by_the_sum_of_the_reports_ids() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_filter_by_the_sum_of_the_reports_ids_against_the_employees_own_id() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_filter_by_the_sum_of_the_reports_ids_below_a_bound_leaves_out_who_has_none() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_filter_by_the_sum_of_the_reports_reports_ids() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_join_of_the_joined_names_of_the_reports() {}

    @Test
    @Ignore("the column function percentile")
    public void t_percentile_of_the_sums_of_the_reports_ids_by_manager() {}

    @Test
    @Ignore("the column function percentile")
    public void t_percentiles_of_the_sums_of_the_reports_ids() {}

    @Test
    @Ignore("windows beside aggregates")
    public void t_running_total_of_the_largest_sums_of_the_reports_ids_in_their_order() {}

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_sum_of_the_sums_of_the_reports_ids_by_manager() {}

    @Test
    public void t_the_earliest_date_of_each_manager_is_after_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/the_earliest_date_of_each_manager_is_after_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, _1: x|$x.startDate])->groupBy(~['Manager Name'], ~[first: x|$x._1 : y|$y->min()])->filter(x|($x.first > '2020-01-01'))->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate/the_earliest_date_of_each_manager_is_after_a_date_written_as_text"), true);
    }

    @Test
    public void t_the_key_of_the_root_beside_an_aggregate_of_the_reports_is_grouped_once() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/the_key_of_the_root_beside_an_aggregate_of_the_reports_is_grouped_once.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, _1: x|$x.employees.id])->groupBy(~[Id], ~[reports: x|$x._1 : y|$y->count()])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_aggregate/the_key_of_the_root_beside_an_aggregate_of_the_reports_is_grouped_once"), true);
    }

    @Test
    public void t_the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate/the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, _1: x|$x.startDate])->groupBy(~['Manager Name'], ~[last: x|$x._1 : y|$y->max()])->filter(x|($x.last <= '2021-03-01'))->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate/the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text"), true);
    }

    @Test
    @Ignore("windows beside aggregates")
    public void t_total_of_the_largest_sums_of_the_reports_ids_by_the_smallest_count_of_the_reports() {}
}
