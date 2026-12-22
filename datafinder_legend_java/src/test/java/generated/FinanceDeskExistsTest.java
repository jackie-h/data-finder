package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/desk_exists: do not edit.
public class FinanceDeskExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_step_given_a_value_filters_inside_the_sub_select() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/a_step_given_a_value_filters_inside_the_sub_select.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.name == 'Beta Inc' && $e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/desk_exists/a_step_given_a_value_filters_inside_the_sub_select"), false, false);
    }

    @Test
    public void t_a_step_given_a_value_that_matches_no_current_row_is_no_row() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/a_step_given_a_value_that_matches_no_current_row_is_no_row.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.name == 'Acme Ltd' && $e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/desk_exists/a_step_given_a_value_that_matches_no_current_row_is_no_row"), false, false);
    }

    @Test
    public void t_exists_to_many_is_one_row_however_many_rows_match() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/exists_to_many_is_one_row_however_many_rows_match.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/desk_exists/exists_to_many_is_one_row_however_many_rows_match"), false, false);
    }

    @Test
    public void t_not_exists_to_many_is_a_row_with_no_match() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/not_exists_to_many_is_a_row_with_no_match.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "finance/desk_exists/not_exists_to_many_is_a_row_with_no_match"), true, false);
    }

    @Test
    public void t_not_exists_with_a_step_given_a_value() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/not_exists_with_a_step_given_a_value.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.name == 'Beta Inc' && $e.processing_time == '2024-09-01 12:00:00')->isEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "finance/desk_exists/not_exists_with_a_step_given_a_value"), true, false);
    }

    @Test
    public void t_the_step_is_milestoned_inside_the_sub_select() throws Exception {
        LegendHarness.assertRows("finance/expected/desk_exists/the_step_is_milestoned_inside_the_sub_select.csv", LegendHarness.run("finance/models/finance_mapping_Desk.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Desk.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2021-06-01 12:00:00')->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/desk_exists/the_step_is_milestoned_inside_the_sub_select"), false, false);
    }
}
