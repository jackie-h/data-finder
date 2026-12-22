package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/account_position_exists: do not edit.
public class FinanceAccountPositionExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_step_given_a_value_filters_inside_the_sub_select() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_given_a_value_filters_inside_the_sub_select.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->filter(e|$e.quantity == 200.0)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/a_step_given_a_value_filters_inside_the_sub_select"), false, false);
    }

    @Test
    public void t_a_step_given_a_value_that_matches_several_rows_counts_a_row_once() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_given_a_value_that_matches_several_rows_counts_a_row_once.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->filter(e|$e.quantity == 100.0)->isNotEmpty())->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_counts_a_row_once"), false, false);
    }

    @Test
    public void t_a_step_given_a_value_that_matches_several_rows_is_one_row() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_given_a_value_that_matches_several_rows_is_one_row.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->filter(e|$e.quantity == 100.0)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_is_one_row"), false, false);
    }

    @Test
    public void t_a_step_with_a_business_date_with_no_position_is_no_row() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_with_a_business_date_with_no_position_is_no_row.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions(%2023-02-01)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/a_step_with_a_business_date_with_no_position_is_no_row"), false, false);
    }

    @Test
    public void t_a_step_with_its_own_business_date_uses_it_inside_the_sub_select() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_with_its_own_business_date_uses_it_inside_the_sub_select.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions(%2023-01-16)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/a_step_with_its_own_business_date_uses_it_inside_the_sub_select"), false, false);
    }

    @Test
    public void t_a_step_with_its_own_processing_time_uses_it_inside_the_sub_select() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/a_step_with_its_own_processing_time_uses_it_inside_the_sub_select.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->filter(e|$e.processing_time == '2023-01-12 12:00:00')->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/a_step_with_its_own_processing_time_uses_it_inside_the_sub_select"), false, false);
    }

    @Test
    public void t_exists_to_many_counts_a_row_once() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/exists_to_many_counts_a_row_once.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->isNotEmpty())->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "finance/account_position_exists/exists_to_many_counts_a_row_once"), false, false);
    }

    @Test
    public void t_exists_to_many_is_one_row_however_many_rows_match() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/exists_to_many_is_one_row_however_many_rows_match.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/exists_to_many_is_one_row_however_many_rows_match"), false, false);
    }

    @Test
    public void t_not_exists_to_many_is_a_row_with_no_match() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/not_exists_to_many_is_a_row_with_no_match.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->isEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/not_exists_to_many_is_a_row_with_no_match"), false, false);
    }

    @Test
    public void t_reading_a_value_through_the_step_keeps_a_row_for_each_match() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.positions->isNotEmpty())->project(~[Name: x|$x.name, 'Positions Quantity': x|$x.positions.quantity])->sort([ascending(~'Positions Quantity')])\n}\n", "finance/account_position_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match"), true, false);
    }

    @Test
    public void t_two_to_many_steps_do_not_multiply_each_other() throws Exception {
        LegendHarness.assertRows("finance/expected/account_position_exists/two_to_many_steps_do_not_multiply_each_other.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2023-02-01T12:00:00)->filter(x|($x.trades->isNotEmpty() && $x.positions->isNotEmpty()))->project(~[Name: x|$x.name])\n}\n", "finance/account_position_exists/two_to_many_steps_do_not_multiply_each_other"), false, false);
    }
}
