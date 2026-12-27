package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/branch: do not edit.
public class FinanceBranchTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_navigation_at_another_time_is_another_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/a_navigation_at_another_time_is_another_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name == 'Beta Inc'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2021-06-01 12:00:00').name])\n}\n", "finance/branch/a_navigation_at_another_time_is_another_join"), false, false);
    }

    @Test
    public void t_a_navigation_given_other_arguments_is_another_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/a_navigation_given_other_arguments_is_another_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.name == 'Beta Inc' && $e.processing_time == '2024-09-01 12:00:00').name == 'Beta Inc'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, _s0: x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name])->sort([ascending(~_s0)])->select(~[City, 'Accounts Name'])\n}\n", "finance/branch/a_navigation_given_other_arguments_is_another_join"), true, false);
    }

    @Test
    public void t_a_sort_of_the_step_the_filter_reads_is_the_same_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/a_sort_of_the_step_the_filter_reads_is_the_same_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name == 'Beta Inc'))->project(~[city: x|$x.city, accounts_name: x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, _s0: x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').id])->sort([ascending(~_s0)])->select(~[city, accounts_name])->filter(row|($row.city == 'New York'))\n}\n", "finance/branch/a_sort_of_the_step_the_filter_reads_is_the_same_join"), true, false);
    }

    @Test
    public void t_non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2023-12-01 12:00:00').name])->sort([ascending(~City)])\n}\n", "finance/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given"), true, false);
    }

    @Test
    public void t_non_milestoned_root_reads_the_earlier_version_at_an_earlier_time() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2021-06-01 12:00:00').name])->sort([ascending(~City)])\n}\n", "finance/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time"), true, false);
    }

    @Test
    public void t_the_same_dated_navigation_written_twice_is_one_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/the_same_dated_navigation_written_twice_is_one_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name == 'Beta Inc'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name])\n}\n", "finance/branch/the_same_dated_navigation_written_twice_is_one_join"), false, false);
    }

    @Test
    public void t_the_same_path_of_two_steps_written_twice_is_the_same_joins() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/the_same_path_of_two_steps_written_twice_is_the_same_joins.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades.symbol == 'MSFT'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, 'Accounts Trades Symbol': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades.symbol])\n}\n", "finance/branch/the_same_path_of_two_steps_written_twice_is_the_same_joins"), false, false);
    }

    @Test
    public void t_the_second_step_given_another_time_is_another_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/the_second_step_given_another_time_is_another_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades->filter(e|$e.processing_time == '2021-06-01 12:00:00').symbol == 'GOOG'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, 'Accounts Trades Symbol': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades.symbol])\n}\n", "finance/branch/the_second_step_given_another_time_is_another_join"), false, false);
    }

    @Test
    public void t_the_second_step_given_its_own_time_written_twice_is_one_join() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/the_second_step_given_its_own_time_written_twice_is_one_join.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->filter(x|($x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades->filter(e|$e.processing_time == '2021-06-01 12:00:00').symbol == 'GOOG'))->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').name, 'Accounts Trades Symbol': x|$x.accounts->filter(e|$e.processing_time == '2024-09-01 12:00:00').trades->filter(e|$e.processing_time == '2021-06-01 12:00:00').symbol])\n}\n", "finance/branch/the_second_step_given_its_own_time_written_twice_is_one_join"), false, false);
    }
}
