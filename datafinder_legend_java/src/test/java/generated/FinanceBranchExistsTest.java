package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/branch_exists: do not edit.
public class FinanceBranchExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_exists_and_not_exists_on_one_step_cover_every_row_once() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/exists_and_not_exists_on_one_step_cover_every_row_once.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isNotEmpty() || $x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isEmpty()))->project(~[City: x|$x.city])->sort([ascending(~City)])\n}\n", "finance/branch_exists/exists_and_not_exists_on_one_step_cover_every_row_once"), true, false);
    }

    @Test
    public void t_exists_to_many_counts_a_row_once() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/exists_to_many_counts_a_row_once.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "finance/branch_exists/exists_to_many_counts_a_row_once"), false, false);
    }

    @Test
    public void t_exists_to_many_is_one_row_however_many_rows_match() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/exists_to_many_is_one_row_however_many_rows_match.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[City: x|$x.city])\n}\n", "finance/branch_exists/exists_to_many_is_one_row_however_many_rows_match"), false, false);
    }

    @Test
    public void t_not_exists_to_many_is_a_row_with_no_match() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/not_exists_to_many_is_a_row_with_no_match.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isEmpty())->project(~[City: x|$x.city])\n}\n", "finance/branch_exists/not_exists_to_many_is_a_row_with_no_match"), false, false);
    }

    @Test
    public void t_reading_a_value_through_the_step_keeps_a_row_for_each_match() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00')->isNotEmpty())->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, _s0: x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name])->sort([ascending(~_s0)])->select(~[City, 'Accounts Name'])\n}\n", "finance/branch_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match"), true, false);
    }

    @Test
    public void t_the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given() throws Exception {
        LegendHarness.assertRows("finance/expected/branch_exists/the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|$x.accounts->filter(e|$e.processing_time == '2021-06-01 12:00:00')->isNotEmpty())->project(~[City: x|$x.city])\n}\n", "finance/branch_exists/the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given"), false, false);
    }
}
